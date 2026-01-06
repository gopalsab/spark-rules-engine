
"""
Parallel Spark SQL Rule Execution for Risk Analysis Migration
This script executes 1000+ Oracle Stored Procedure rules (converted to Spark SQL)
in parallel using ThreadPoolExecutor to improve performance.
"""

from concurrent.futures import ThreadPoolExecutor, as_completed
from pyspark.sql import SparkSession
from datetime import datetime
import logging

# Configure logging to track execution progress and errors
logging.basicConfig(
    level=logging.INFO,
    format='%(asctime)s - %(levelname)s - %(message)s'
)
logger = logging.getLogger(__name__)

# Initialize Spark Session
# This creates or reuses an existing Spark session
spark = SparkSession.builder \
    .appName("ParallelRiskAnalysisRules") \
    .config("spark.scheduler.mode", "FAIR") \
    .config("spark.sql.shuffle.partitions", "800") \
    .config("spark.default.parallelism", "800") \
    .getOrCreate()

# Set Spark scheduler to FAIR mode for better parallel job execution
spark.sparkContext.setLocalProperty("spark.scheduler.pool", "production")


def execute_rule(rule_id, rule_sql):
    """
    Execute a single Spark SQL rule query.
    
    This function wraps the Spark SQL execution with error handling
    and optional result processing/writing logic.
    
    Args:
        rule_id (str/int): Unique identifier for the rule (for tracking)
        rule_sql (str): The Spark SQL query string to execute
        
    Returns:
        dict: Contains rule_id, status, result DataFrame or error message
    """
    start_time = datetime.now()
    
    try:
        logger.info(f"Starting execution of Rule {rule_id}")
        
        # Execute the SQL query using Spark's built-in sql() function
        result_df = spark.sql(rule_sql)
        
        # IMPORTANT: Spark uses lazy evaluation
        # Add an action to trigger actual execution
        # Choose ONE of these based on your needs:
        
        # Option 1: Count records (lightweight, just triggers execution)
        record_count = result_df.count()
        
        # Option 2: Write results to S3 (if you need to persist)
        # output_path = f"s3://your-bucket/risk-analysis/rule_{rule_id}/"
        # result_df.write.mode("overwrite").parquet(output_path)
        
        # Option 3: Cache if other rules depend on this result
        # result_df.cache()
        
        # Option 4: Collect results (only for small datasets!)
        # results = result_df.collect()
        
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
                          Example: {'rule_1': 'SELECT ...', 'rule_2': 'SELECT ...'}
        max_workers (int): Number of parallel threads (default: 8)
                          Adjust based on cluster size and resources
                          
    Returns:
        dict: Results for all rules with execution statistics
    """
    total_rules = len(rules_dict)
    logger.info(f"Starting parallel execution of {total_rules} rules with {max_workers} workers")
    
    start_time = datetime.now()
    results = {}
    
    # Create thread pool and submit all rules for execution
    with ThreadPoolExecutor(max_workers=max_workers) as executor:
        
        # Submit all rules to the executor
        # This creates a future object for each rule
        future_to_rule = {
            executor.submit(execute_rule, rule_id, sql): rule_id 
            for rule_id, sql in rules_dict.items()
        }
        
        # Process results as they complete (not in submission order)
        # This provides real-time progress updates
        completed = 0
        for future in as_completed(future_to_rule):
            rule_id = future_to_rule[future]
            try:
                result = future.result()
                results[rule_id] = result
                completed += 1
                
                # Log progress every 50 rules
                if completed % 50 == 0:
                    logger.info(f"Progress: {completed}/{total_rules} rules completed")
                    
            except Exception as e:
                logger.error(f"Unexpected error processing rule {rule_id}: {str(e)}")
                results[rule_id] = {
                    'rule_id': rule_id,
                    'status': 'FAILED',
                    'error': f"Unexpected error: {str(e)}"
                }
    
    # Calculate summary statistics
    total_time = (datetime.now() - start_time).total_seconds()
    successful = sum(1 for r in results.values() if r['status'] == 'SUCCESS')
    failed = sum(1 for r in results.values() if r['status'] == 'FAILED')
    
    logger.info(f"
{'='*60}")
    logger.info(f"Execution Summary:")
    logger.info(f"Total Rules: {total_rules}")
    logger.info(f"Successful: {successful}")
    logger.info(f"Failed: {failed}")
    logger.info(f"Total Execution Time: {total_time:.2f} seconds")
    logger.info(f"Average Time per Rule: {total_time/total_rules:.2f} seconds")
    logger.info(f"{'='*60}
")
    
    return results


# ============================================================================
# MAIN EXECUTION
# ============================================================================

if __name__ == "__main__":
    
    # Define your 1000 rules here
    # Replace these example queries with your actual Oracle SP converted queries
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
        """,
        
        # Add all your 1000 rules here...
        # You can load them from a configuration file or database
        # Example: Load from JSON file
        # import json
        # with open('rules_config.json', 'r') as f:
        #     rules = json.load(f)
    }
    
    # Execute all rules in parallel
    # Adjust max_workers based on your EMR cluster configuration:
    # - Small cluster (< 10 nodes): max_workers = 8
    # - Medium cluster (10-50 nodes): max_workers = 16
    # - Large cluster (> 50 nodes): max_workers = 32
    
    results = execute_rules_in_parallel(rules, max_workers=8)
    
    # Process results
    # Example: Write failed rules to a log file for investigation
    failed_rules = [r for r in results.values() if r['status'] == 'FAILED']
    if failed_rules:
        logger.warning(f"Found {len(failed_rules)} failed rules:")
        for failed in failed_rules:
            logger.warning(f"  Rule {failed['rule_id']}: {failed['error']}")
    
    # Example: Combine successful results if needed
    successful_results = [r['result'] for r in results.values() 
                         if r['status'] == 'SUCCESS' and r['result'] is not None]
    
    # Optional: Union all results into a single DataFrame
    # if successful_results:
    #     from functools import reduce
    #     combined_df = reduce(lambda df1, df2: df1.union(df2), successful_results)
    #     combined_df.write.mode("overwrite").parquet("s3://bucket/combined-results/")
    
    logger.info("All rules execution completed!")

