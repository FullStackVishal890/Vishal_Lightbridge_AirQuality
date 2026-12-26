import mysql.connector
from datetime import datetime
import gvl

import json
import os



# Get the directory where database.py is located
PROJECT_DIR = os.path.dirname(os.path.abspath(__file__))

# Go one level up to the parent folder
PARENT_DIR = os.path.dirname(PROJECT_DIR)

# Path to external config.json
CONFIG_JSON_PATH = os.path.join(PARENT_DIR, "config.json")


# Load database configuration
with open(CONFIG_JSON_PATH, "r") as file:
    db_config = json.load(file)

# Cloud database connection parameters
cloud_conn_params = db_config["database"]

print("✅ Database configuration loaded successfully")

print ("database connected")


def insert_record(data):
    # local_insert_record(data)
    # return
    print("data=-=-=-==-=",data)
    try:
      mydb = mysql.connector.connect(**cloud_conn_params)

      mycursor = mydb.cursor()

      timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')
      # Split the timestamp into date and time
      dt, tm = timestamp.split(' ')
      
      sql = "INSERT INTO lightbridge_air_quality(loc,dttm,dt,tm,temp,rh,co2,pm25,pm10,tvoc)"
      sql = sql +" VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
      
      
      print("(())==>",data)
      print("{[]}==>",data["aq_id"])
      # if 'meter_id' not in data or 'meter_name' not in data:
      #       print("Error: 'meter_id' or 'meter_name' is missing from the data.")
      #       return
      val = (
            data['aq_name'],
            timestamp,
            dt,
            tm,
            data['parameters']['temp'],
            data['parameters']['rh'],
            data['parameters']['co2'],
            data['parameters']['pm25'],
            data['parameters']['pm10'],
            data['parameters']['tvoc']
            
        )
     
      
      print("valuessss==>",val)

      mycursor.execute(sql, val)
      
      
      mydb.commit()
      print(mycursor.rowcount, "record inserted at Aws.")
      mycursor.close()
      mydb = None

      # local_insert_record(data)
    except:
      print("Error while inserting data to the cloud database")
      local_insert_record(data)
    finally:
      # Close cursor
      if mycursor:
          mycursor.close()
      # Close connection
      if mydb:
          mydb.close()


def local_insert_record(data):
    print("data inserting in local db=-=-=-==-=")
    try:
      print("Inside try local db")
      mydb = mysql.connector.connect(
        host="localhost",
        user="root",
        password="root",
        database="lightbridge_db"
      )
      # print("after mybd con local db")

      mycursor = mydb.cursor()

      # print("after cur")
        
      timestamp = datetime.now().strftime('%Y-%m-%d %H:%M:%S')

      # Split the timestamp into date and time
      dt, tm = timestamp.split(' ') 

      sql = "INSERT INTO local_lightbridge_air_quality(loc,dttm,dt,tm,temp,rh,co2,pm25,pm10,tvoc)"
      sql = sql +" VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
      
      val = (
            data['aq_name'],
            timestamp,
            dt,
            tm,
            data['parameters']['temp'],
            data['parameters']['rh'],
            data['parameters']['co2'],
            data['parameters']['pm25'],
            data['parameters']['pm10'],
            data['parameters']['tvoc']
            
        )
    
      
      print("valuessss==>",val)
     
      mycursor.execute(sql, val)
      
      mydb.commit()
      print(mycursor.rowcount, "record inserted at Local.")
      mycursor.close()
      mydb = None
    except Exception as e:
      print("Error---->",e)
      print("Error while inserting data to the database") 
    finally:
      # Close cursor
      if mycursor:
          mycursor.close()
      # Close connection
      if mydb:
          mydb.close()


local_conn_params = {
    'host': 'localhost',
    'user': 'root',
    'password': 'root',
    'database': 'lightbridge_db'
}


# ///////////////////////////////////////////////////
# Table names
local_table = 'local_lightbridge_air_quality'
cloud_table = 'lightbridge_air_quality'

def transfer_and_delete_data(local_conn_params, cloud_conn_params, local_table, cloud_table):
    local_conn = None
    cloud_conn = None
    try:
        print("inside the transfer(((())))")
        # Connect to the local database
        local_conn = mysql.connector.connect(**local_conn_params)
        local_cursor = local_conn.cursor()

        # Check if data exists in the local table
        local_cursor.execute(f"SELECT COUNT(*) FROM {local_table}")
        record_count = local_cursor.fetchone()[0]
        print("record,===>",record_count)

        if record_count == 0:
            print("No data to transfer=====.")
            return

        # Retrieve data from the local table
        local_cursor.execute(f"SELECT * FROM {local_table}")
        rows = local_cursor.fetchall()



        # Connect to the cloud database
        cloud_conn = mysql.connector.connect(**cloud_conn_params)
        print("cloud_conn",cloud_conn)
        cloud_cursor = cloud_conn.cursor()

        # Get the column names from the local table
        column_names = [i[0] for i in local_cursor.description if i[0] != 'id']
        columns = ', '.join(column_names)
        placeholders = ', '.join(['%s'] * len(column_names))

        # Insert data into the cloud table
        sql_insert_query = f"INSERT INTO {cloud_table} ({columns}) VALUES ({placeholders})"
        filtered_rows = [tuple(row[i] for i in range(len(row)) if local_cursor.description[i][0] != 'id')for row in rows]
        # print("filtered_row==00==>",filtered_rows)
        cloud_cursor.executemany(sql_insert_query, filtered_rows)
        cloud_conn.commit()
        print(f"{cloud_cursor.rowcount} records inserted into cloud database.")

        # # Delete data from the local table
        local_cursor.execute(f"DELETE FROM {local_table}")
        local_conn.commit()
        print(f"All records deleted from local table '{local_table}'.")

    except mysql.connector.Error as error:
        print("Error:", error)
    finally:
        if local_conn and local_conn.is_connected():
            local_cursor.close()
            local_conn.close()
        if cloud_conn and cloud_conn.is_connected():
            cloud_cursor.close()
            cloud_conn.close()
            
