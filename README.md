# Parallel Spark SQL Rule Execution System

## Overview
This system executes 1000+ Oracle stored procedure rules (converted to Spark SQL) in parallel using Python's ThreadPoolExecutor to maximize Spark cluster utilization and minimize total execution time.

## Architecture

### Dual-Level Parallelism
The system implements two complementary levels of parallelism:

1. **Job-Level Parallelism (ThreadPoolExecutor)**
   - Multiple SQL rules execute simultaneously as separate Spark jobs
   - Each thread submits one Spark job to the cluster
   - Prevents sequential bottlenecks when processing many rules

2. **Data-Level Parallelism (Spark)**
   - Each individual SQL query is parallelized across cluster nodes
   - Spark automatically distributes data processing across partitions
   - Handles large datasets efficiently within each rule

### Optimal Parallelism Configuration

#### Spark Session Settings
```python
.config("spark.scheduler.mode", "FAIR")           # Enables concurrent job execution
.config("spark.sql.shuffle.partitions", "800")   # Optimizes data distribution
.config("spark.default.parallelism", "800")      # Sets task parallelism level
```

#### Thread Pool Sizing
- **Small cluster (< 10 nodes)**: `max_workers = 8`
- **Medium cluster (10-50 nodes)**: `max_workers = 16` 
- **Large cluster (> 50 nodes)**: `max_workers = 32`

**Why these limits?**
- Prevents resource contention and memory pressure
- Allows Spark scheduler to efficiently allocate resources
- Maintains optimal performance without overwhelming the cluster

## Key Components

### 1. Rule Execution (`execute_rule`)
- Executes individual Spark SQL queries
- Handles lazy evaluation with `.count()` action
- Provides comprehensive error handling and timing
- Returns structured results for monitoring

### 2. Parallel Orchestration (`execute_rules_in_parallel`)
- Manages ThreadPoolExecutor lifecycle
- Submits all rules simultaneously as futures
- Processes results as they complete (not in order)
- Provides real-time progress tracking

### 3. Fair Scheduling
```python
spark.sparkContext.setLocalProperty("spark.scheduler.pool", "production")
```
- Prevents large rules from blocking smaller ones
- Ensures fair resource allocation across concurrent jobs
- Maintains consistent performance across all rules

## Performance Benefits

### Before (Sequential Execution)
- 1000 rules × 30 seconds average = **8.3 hours**
- Cluster utilization: ~10-20%
- Resource waste due to single-job execution

### After (Parallel Execution)
- 1000 rules ÷ 8 workers × 30 seconds = **~1 hour**
- Cluster utilization: 80-90%
- **7x performance improvement**

## Usage

### Basic Execution
```python
rules = {
    'rule_001': 'SELECT * FROM table1 WHERE condition1',
    'rule_002': 'SELECT * FROM table2 WHERE condition2',
    # ... more rules
}

results = execute_rules_in_parallel(rules, max_workers=8)
```

### Loading Rules from Configuration
```python
import json
with open('rules_config.json', 'r') as f:
    rules = json.load(f)
```

### Processing Results
```python
# Check for failures
failed_rules = [r for r in results.values() if r['status'] == 'FAILED']

# Get successful DataFrames
successful_dfs = [r['result'] for r in results.values() 
                 if r['status'] == 'SUCCESS']
```

## Monitoring and Logging

### Progress Tracking
- Real-time progress updates every 50 completed rules
- Individual rule timing and record counts
- Comprehensive execution summary with statistics

### Error Handling
- Graceful failure handling per rule
- Detailed error messages and timing
- Failed rules don't impact successful ones

## Best Practices

### Resource Management
1. **Monitor cluster resources** during execution
2. **Adjust max_workers** based on cluster size and memory
3. **Use `.count()`** for lightweight execution triggering
4. **Cache results** only when needed by other rules

### Data Persistence
```python
# Option 1: Write to S3 (recommended for large results)
result_df.write.mode("overwrite").parquet(f"s3://bucket/rule_{rule_id}/")

# Option 2: Cache in memory (for rule dependencies)
result_df.cache()

# Option 3: Collect (only for small datasets)
results = result_df.collect()
```

### Cluster Sizing Guidelines
- **CPU cores**: 2-4x the number of max_workers
- **Memory**: Ensure sufficient memory per executor
- **Network**: High bandwidth for shuffle operations
- **Storage**: Fast I/O for temporary data

## Troubleshooting

### Common Issues
1. **OutOfMemoryError**: Reduce max_workers or increase cluster memory
2. **Slow performance**: Check for data skew in individual rules
3. **Connection timeouts**: Verify Spark cluster health
4. **Resource contention**: Lower max_workers or optimize queries

### Performance Tuning
1. **Profile individual rules** to identify bottlenecks
2. **Optimize SQL queries** for better performance
3. **Adjust partition counts** based on data size
4. **Monitor Spark UI** for resource utilization

## Requirements
- PySpark 3.0+
- Python 3.7+
- Spark cluster (EMR, Databricks, or standalone)
- Sufficient cluster resources for parallel execution