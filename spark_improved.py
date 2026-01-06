"""
Parallel Spark SQL Rule Execution for Risk Analysis Migration
This script executes 1000+ Oracle Stored Procedure rules (converted to Spark SQL)
in parallel using ThreadPoolExecutor to improve performance.
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql import SparkSession
from datetime import datetime
import logging
import json
import os

# Configure logging to track execution progress and errors
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

def create_spark_session():
    """Create optimized Spark session with proper configuration."""
    return SparkSession.builder \
        .appName("ParallelRiskAnalysisRules") \
        .config("spark.scheduler.mode", "FAIR") \
        .config("spark.sql.shuffle.partitions", "800") \
        .config("spark.default.parallelism", "800") \
        .config("spark.sql.adaptive.enabled", "true") \
        .config("spark.sql.adaptive.coalescePartitions.enabled", "true") \
        .config("spark.serializer", "org.apache.spark.serializer.KryoSerializer") \
        .getOrCreate()

# Initialize Spark Session
spark = create_spark_session()

# Set Spark scheduler to FAIR mode for better parallel job execution
spark.sparkContext.setLocalProperty("spark.scheduler.pool", "production")

def execute_rule(rule_id, rule_sql):
    """
    Execute a single Spark SQL rule query.
    
    Args:
        rule_id (str/int): Unique identifier for the rule
        rule_sql (str): The Spark SQL query string to execute
        
    Returns:
        dict: Contains rule_id, status, result DataFrame or error message
    """
    start_time = datetime.now()
    
    try:
        logger.info(f"Starting execution of Rule {rule_id}")
        
        # Validate SQL query is not empty
        if not rule_sql or not rule_sql.strip():
            raise ValueError("Empty SQL query provided")
        
        # Execute the SQL query using Spark's built-in sql() function
        result_df = spark.sql(rule_sql.strip())
        
        # Trigger execution and get record count
        record_count = result_df.count()
        
        execution_time = (datetime.now() - start_time).total_seconds()
        logger.info(f"Rule {rule_id} completed in {execution_time:.2f} seconds - {record_count} records")
        
        return {
            'rule_id': rule_id,
            'status': 'SUCCESS',
            'record_count': record_count,
            'execution_time': execution_time,
            'result': result_df
        }
        
    except Exception as e:
        execution_time = (datetime.now() - start_time).total_seconds()
        error_msg = str(e)
        logger.error(f"Rule {rule_id} failed after {execution_time:.2f} seconds: {error_msg}")
        
        return {
            'rule_id': rule_id,
            'status': 'FAILED',
            'error': error_msg,
            'execution_time': execution_time,
            'result': None
        }

def execute_rules_in_parallel(rules_dict, max_workers=8):
    """
    Execute multiple Spark SQL rules in parallel using ThreadPoolExecutor.
    
    Args:
        rules_dict (dict): Dictionary with rule_id as key and SQL query as value
        max_workers (int): Number of parallel threads (default: 8)
                          
    Returns:
        dict: Results for all rules with execution statistics
    """
    if not rules_dict:
        logger.warning("No rules provided for execution")
        return {}
    
    total_rules = len(rules_dict)
    logger.info(f"Starting parallel execution of {total_rules} rules with {max_workers} workers")
    
    start_time = datetime.now()
    results = {}
    
    # Create thread pool and submit all rules for execution
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        
        # Submit all rules to the executor
        future_to_rule = {
            executor.submit(execute_rule, rule_id, sql): rule_id 
            for rule_id, sql in rules_dict.items()
        }
        
        # Process results as they complete
        completed = 0
        for future in as_completed(future_to_rule):
            rule_id = future_to_rule[future]
            try:
                result = future.result()
                results[rule_id] = result
                completed += 1
                
                # Log progress every 50 rules or at completion
                if completed % 50 == 0 or completed == total_rules:
                    logger.info(f"Progress: {completed}/{total_rules} rules completed")
                    
            except Exception as e:
                logger.error(f"Unexpected error processing rule {rule_id}: {str(e)}")
                results[rule_id] = {
                    'rule_id': rule_id,
                    'status': 'FAILED',
                    'error': f"Unexpected error: {str(e)}",
                    'execution_time': 0,
                    'result': None
                }
    
    # Calculate summary statistics
    total_time = (datetime.now() - start_time).total_seconds()
    successful = sum(1 for r in results.values() if r['status'] == 'SUCCESS')
    failed = sum(1 for r in results.values() if r['status'] == 'FAILED')
    
    logger.info(f"\n{'='*60}")
    logger.info(f"Execution Summary:")
    logger.info(f"Total Rules: {total_rules}")
    logger.info(f"Successful: {successful}")
    logger.info(f"Failed: {failed}")
    logger.info(f"Success Rate: {(successful/total_rules)*100:.1f}%")
    logger.info(f"Total Execution Time: {total_time:.2f} seconds")
    logger.info(f"Average Time per Rule: {total_time/total_rules:.2f} seconds")
    logger.info(f"{'='*60}\n")
    
    return results

def load_rules_from_file(file_path):
    """Load rules from JSON configuration file."""
    try:
        with open(file_path, 'r') as f:
            return json.load(f)
    except FileNotFoundError:
        logger.error(f"Rules file not found: {file_path}")
        return {}
    except json.JSONDecodeError as e:
        logger.error(f"Invalid JSON in rules file: {e}")
        return {}

def save_results_to_file(results, output_path):
    """Save execution results to JSON file."""
    try:
        # Convert results to serializable format
        serializable_results = {}
        for rule_id, result in results.items():
            serializable_results[rule_id] = {
                'rule_id': result['rule_id'],
                'status': result['status'],
                'execution_time': result['execution_time']
            }
            if result['status'] == 'SUCCESS':
                serializable_results[rule_id]['record_count'] = result['record_count']
            else:
                serializable_results[rule_id]['error'] = result['error']
        
        with open(output_path, 'w') as f:
            json.dump(serializable_results, f, indent=2)
        logger.info(f"Results saved to: {output_path}")
    except Exception as e:
        logger.error(f"Failed to save results: {e}")

def get_optimal_max_workers():
    """Determine optimal max_workers based on available resources."""
    try:
        # Get Spark context info
        sc = spark.sparkContext
        total_cores = sc.defaultParallelism
        
        # Conservative approach: use 1/4 of available parallelism
        optimal_workers = max(4, min(32, total_cores // 4))
        logger.info(f"Detected {total_cores} total cores, using {optimal_workers} workers")
        return optimal_workers
    except:
        logger.warning("Could not detect cluster resources, using default 8 workers")
        return 8

# ============================================================================
# MAIN EXECUTION
# ============================================================================

if __name__ == "__main__":
    
    # Load rules from file if exists, otherwise use sample rules
    rules_file = "rules_config.json"
    if os.path.exists(rules_file):
        rules = load_rules_from_file(rules_file)
        logger.info(f"Loaded {len(rules)} rules from {rules_file}")
    else:
        # Sample rules for testing
        rules = {
            'rule_001': """
                SELECT customer_id, risk_score, transaction_amount
                FROM transactions
                WHERE risk_score > 80
                AND transaction_date = current_date()
            """,
            
            'rule_002': """
                SELECT account_id, fraud_indicator
                FROM accounts
                WHERE status = 'ACTIVE'
                AND last_activity_date >= date_sub(current_date(), 30)
            """,
            
            'rule_003': """
                SELECT t.transaction_id, c.customer_name, t.amount
                FROM transactions t
                JOIN customers c ON t.customer_id = c.customer_id
                WHERE t.amount > 50000
            """
        }
        logger.info(f"Using {len(rules)} sample rules")
    
    if not rules:
        logger.error("No rules to execute. Exiting.")
        exit(1)
    
    # Determine optimal number of workers
    max_workers = get_optimal_max_workers()
    
    # Execute all rules in parallel
    results = execute_rules_in_parallel(rules, max_workers=max_workers)
    
    # Save results to file
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    results_file = f"execution_results_{timestamp}.json"
    save_results_to_file(results, results_file)
    
    # Process and log failed rules
    failed_rules = [r for r in results.values() if r['status'] == 'FAILED']
    if failed_rules:
        logger.warning(f"Found {len(failed_rules)} failed rules:")
        for failed in failed_rules[:10]:  # Show first 10 failures
            logger.warning(f"  Rule {failed['rule_id']}: {failed['error']}")
        if len(failed_rules) > 10:
            logger.warning(f"  ... and {len(failed_rules) - 10} more failures")
    
    # Optional: Combine successful results
    successful_results = [r['result'] for r in results.values() 
                         if r['status'] == 'SUCCESS' and r['result'] is not None]
    
    logger.info(f"Execution completed! Results saved to {results_file}")
    
    # Clean up Spark session
    spark.stop()