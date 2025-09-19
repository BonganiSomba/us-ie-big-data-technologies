#!/usr/bin/env python3
"""
Student Assignment - Question 4.5
Parametrized CQL queries for Cassandra wind turbine data
"""

# Set environment variable to force using AsyncioConnection
import os
os.environ["CQLENG_ALLOW_SCHEMA_MANAGEMENT"] = "1"
os.environ["CASSANDRA_CONNECTION_CLASS"] = "cassandra.io.asyncioreactor.AsyncioConnection"

try:
    from cassandra.cluster import Cluster
    from cassandra.auth import PlainTextAuthProvider
    # Explicitly specify the event loop connection class to avoid asyncore issues in Python 3.12+
    from cassandra.io.asyncioreactor import AsyncioConnection
    import uuid
    from datetime import datetime
    CASSANDRA_AVAILABLE = True
except ImportError as e:
    print(f"Cassandra driver not available: {e}")
    print("Please install with: pip install cassandra-driver")
    CASSANDRA_AVAILABLE = False
    import uuid
    from datetime import datetime

class WindTurbineAnalyzer:
    def __init__(self, hosts=['127.0.0.1'], port=9042, keyspace='wind_turbine_data'):
        """Initialize connection to Cassandra cluster"""
        self.cluster = None
        self.session = None
        self.keyspace = keyspace
        self.hosts = hosts
        self.port = port
        
    def connect(self):
        """Establish connection to Cassandra"""
        try:
            # Increase the connection and request timeout
            from cassandra.cluster import ExecutionProfile, EXEC_PROFILE_DEFAULT
            from cassandra.policies import RetryPolicy, ConstantReconnectionPolicy
            
            profile = ExecutionProfile(
                request_timeout=15,  # seconds
                retry_policy=RetryPolicy()
            )
            
            # Create the cluster with appropriate profiles
            self.cluster = Cluster(
                self.hosts, 
                port=self.port,
                execution_profiles={EXEC_PROFILE_DEFAULT: profile},
                reconnection_policy=ConstantReconnectionPolicy(delay=1.0, max_attempts=10),
                connect_timeout=10  # seconds
            )
                
            self.session = self.cluster.connect()
            self.session.set_keyspace(self.keyspace)
            print(f"Connected to Cassandra cluster at {self.hosts}")
            print(f"Using keyspace: {self.keyspace}")
            return True
        except Exception as e:
            print(f"Failed to connect to Cassandra: {e}")
            return False
    
    def disconnect(self):
        """Close connection to Cassandra"""
        if self.cluster:
            self.cluster.shutdown()
            print("Disconnected from Cassandra")
    
    def query_4_4_1_last_updated_record(self, turbine_id, day):
        """
        Question 4.4.1: Retrieve the last updated record for a given day
        
        Args:
            turbine_id (str): UUID of the turbine
            day (str): Date in format 'YYYY-MM-DD'
        
        Returns:
            Row: The most recent record for that turbine on that day
        """
        query = """
        SELECT * FROM sensor_readings 
        WHERE turbine_id = %s AND day = %s 
        LIMIT 1
        """
        
        try:
            turbine_uuid = uuid.UUID(turbine_id)
            result = self.session.execute(query, [turbine_uuid, day])
            row = result.one()
            
            print(f"\n=== Question 4.4.1: Last Updated Record ===")
            print(f"Turbine ID: {turbine_id}")
            print(f"Day: {day}")
            
            if row:
                print(f"Timestamp: {row.timestamp}")
                print(f"Power Output: {row.power_output}")
                print(f"Temperature: {row.temperature}")
                print(f"Wind Speed: {row.wind_speed}")
            else:
                print("No records found for this turbine and day")
            
            return row
            
        except Exception as e:
            print(f"Error executing query 4.4.1: {e}")
            return None
    
    def query_4_4_2_two_sensor_readings(self, turbine_id, day, limit=2):
        """
        Question 4.4.2: Retrieve two sensor readings for a turbine on a given day
        
        Args:
            turbine_id (str): UUID of the turbine
            day (str): Date in format 'YYYY-MM-DD'
            limit (int): Number of records to return (default: 2)
        
        Returns:
            List: List of sensor readings
        """
        query = """
        SELECT * FROM sensor_readings 
        WHERE turbine_id = %s AND day = %s 
        LIMIT %s
        """
        
        try:
            turbine_uuid = uuid.UUID(turbine_id)
            result = self.session.execute(query, [turbine_uuid, day, limit])
            rows = list(result)
            
            print(f"\n=== Question 4.4.2: {limit} Sensor Readings ===")
            print(f"Turbine ID: {turbine_id}")
            print(f"Day: {day}")
            
            if rows:
                for i, row in enumerate(rows, 1):
                    print(f"\nReading {i}:")
                    print(f"  Timestamp: {row.timestamp}")
                    print(f"  Power Output: {row.power_output}")
                    print(f"  Temperature: {row.temperature}")
                    print(f"  Wind Speed: {row.wind_speed}")
            else:
                print("No records found for this turbine and day")
            
            return rows
            
        except Exception as e:
            print(f"Error executing query 4.4.2: {e}")
            return []
    
    def query_4_4_3_count_readings_in_range(self, turbine_id, day, start_time, end_time):
        """
        Question 4.4.3: Count readings in a specific time range
        
        Args:
            turbine_id (str): UUID of the turbine
            day (str): Date in format 'YYYY-MM-DD'
            start_time (str): Start time in ISO format
            end_time (str): End time in ISO format
        
        Returns:
            int: Count of readings in the time range
        """
        query = """
        SELECT COUNT(*) FROM sensor_readings 
        WHERE turbine_id = %s AND day = %s 
        AND timestamp >= %s AND timestamp <= %s
        """
        
        try:
            turbine_uuid = uuid.UUID(turbine_id)
            result = self.session.execute(query, [turbine_uuid, day, start_time, end_time])
            count_row = result.one()
            count = count_row.count if count_row else 0
            
            print(f"\n=== Question 4.4.3: Count Readings in Time Range ===")
            print(f"Turbine ID: {turbine_id}")
            print(f"Day: {day}")
            print(f"Time Range: {start_time} to {end_time}")
            print(f"Total Readings: {count}")
            
            return count
            
        except Exception as e:
            print(f"Error executing query 4.4.3: {e}")
            return 0
    
    def query_4_4_4_turbine_health_check(self, turbine_id, day):
        """
        Question 4.4.4: Determine if a turbine is healthy
        
        Health criteria:
        - Average wind speed between 15 and 25 m/s
        - No more than 5 instances of power output = 0
        
        Args:
            turbine_id (str): UUID of the turbine
            day (str): Date in format 'YYYY-MM-DD'
        
        Returns:
            dict: Health assessment results
        """
        # Query 1: Get average wind speed
        avg_query = """
        SELECT AVG(wind_speed) as avg_wind_speed 
        FROM sensor_readings 
        WHERE turbine_id = %s AND day = %s
        """
        
        # Query 2: Count zero power instances
        zero_power_query = """
        SELECT COUNT(*) FROM sensor_readings 
        WHERE turbine_id = %s AND day = %s AND power_output = 0 
        ALLOW FILTERING
        """
        
        try:
            turbine_uuid = uuid.UUID(turbine_id)
            
            # Get average wind speed
            avg_result = self.session.execute(avg_query, [turbine_uuid, day])
            avg_row = avg_result.one()
            avg_wind_speed = avg_row.avg_wind_speed if avg_row and avg_row.avg_wind_speed else 0
            
            # Get zero power count
            zero_result = self.session.execute(zero_power_query, [turbine_uuid, day])
            zero_row = zero_result.one()
            zero_power_count = zero_row.count if zero_row else 0
            
            # Health assessment
            wind_speed_healthy = 15 <= avg_wind_speed <= 25
            power_healthy = zero_power_count <= 5
            overall_healthy = wind_speed_healthy and power_healthy
            
            health_data = {
                'avg_wind_speed': avg_wind_speed,
                'zero_power_count': zero_power_count,
                'wind_speed_healthy': wind_speed_healthy,
                'power_healthy': power_healthy,
                'overall_healthy': overall_healthy
            }
            
            print(f"\n=== Question 4.4.4: Turbine Health Check ===")
            print(f"Turbine ID: {turbine_id}")
            print(f"Day: {day}")
            print(f"Average Wind Speed: {avg_wind_speed:.2f} m/s")
            print(f"Wind Speed Status: {'HEALTHY' if wind_speed_healthy else 'UNHEALTHY'} (15-25 m/s required)")
            print(f"Zero Power Instances: {zero_power_count}")
            print(f"Power Status: {'HEALTHY' if power_healthy else 'UNHEALTHY'} (≤5 instances allowed)")
            print(f"Overall Health: {'HEALTHY' if overall_healthy else 'UNHEALTHY'}")
            
            return health_data
            
        except Exception as e:
            print(f"Error executing query 4.4.4: {e}")
            return None

def main():
    """Main execution function"""
    print("Wind Turbine Data Analysis - Assignment 4.5")
    print("=" * 50)
    
    if not CASSANDRA_AVAILABLE:
        print("\nCassandra driver is not available.")
        print("To run this script properly:")
        print("1. Install the driver: pip install cassandra-driver")
        print("2. Ensure Cassandra container is running")
        print("3. Run the script again")
        print("\nShowing parameterized query structure for demonstration:")
        demo_queries()
        return
    
    # Default parameters (can be modified)
    TURBINE_ID = "d6a82a95-1b92-4e0a-843c-def36840ff07"
    DAY = "2025-09-19"
    TIME_RANGE_DAY = "2025-09-07"
    START_TIME = "2025-09-07T09:00:00+0000"
    END_TIME = "2025-09-07T10:00:00+0000"
    
    # Initialize analyzer with localhost since we're connecting via port mapping
    analyzer = WindTurbineAnalyzer(hosts=['127.0.0.1'])
    
    if not analyzer.connect():
        print("Failed to connect to Cassandra. Exiting.")
        return
    
    try:
        # Execute all queries
        print(f"\nExecuting all CQL queries for turbine: {TURBINE_ID}")
        
        # Query 4.4.1: Last updated record
        analyzer.query_4_4_1_last_updated_record(TURBINE_ID, DAY)
        
        # Query 4.4.2: Two sensor readings
        analyzer.query_4_4_2_two_sensor_readings(TURBINE_ID, DAY)
        
        # Query 4.4.3: Count readings in time range
        analyzer.query_4_4_3_count_readings_in_range(
            TURBINE_ID, TIME_RANGE_DAY, START_TIME, END_TIME
        )
        
        # Query 4.4.4: Health check
        analyzer.query_4_4_4_turbine_health_check(TURBINE_ID, DAY)
        
    except Exception as e:
        print(f"Error during query execution: {e}")
    
    finally:
        analyzer.disconnect()

def demo_queries():
    """Demonstrate the parameterized query structure"""
    print("\n=== Parameterized Query Structure Demo ===")
    
    queries = {
        "4.4.1 - Last Updated Record": {
            "query": "SELECT * FROM sensor_readings WHERE turbine_id = ? AND day = ? LIMIT 1",
            "parameters": ["turbine_id (UUID)", "day (string)"]
        },
        "4.4.2 - Multiple Sensor Readings": {
            "query": "SELECT * FROM sensor_readings WHERE turbine_id = ? AND day = ? LIMIT ?",
            "parameters": ["turbine_id (UUID)", "day (string)", "limit (int)"]
        },
        "4.4.3 - Count in Time Range": {
            "query": "SELECT COUNT(*) FROM sensor_readings WHERE turbine_id = ? AND day = ? AND timestamp >= ? AND timestamp <= ?",
            "parameters": ["turbine_id (UUID)", "day (string)", "start_time (string)", "end_time (string)"]
        },
        "4.4.4a - Average Wind Speed": {
            "query": "SELECT AVG(wind_speed) as avg_wind_speed FROM sensor_readings WHERE turbine_id = ? AND day = ?",
            "parameters": ["turbine_id (UUID)", "day (string)"]
        },
        "4.4.4b - Zero Power Count": {
            "query": "SELECT COUNT(*) FROM sensor_readings WHERE turbine_id = ? AND day = ? AND power_output = 0 ALLOW FILTERING",
            "parameters": ["turbine_id (UUID)", "day (string)"]
        }
    }
    
    for title, info in queries.items():
        print(f"\n{title}:")
        print(f"  Query: {info['query']}")
        print(f"  Parameters: {', '.join(info['parameters'])}")

if __name__ == "__main__":
    main()