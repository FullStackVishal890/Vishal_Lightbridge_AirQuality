from xmlrpc.client import TRANSPORT_ERROR
import pyads
import json
import os

import threading
# import local_db as db
# import web_service as ws
import mqtt_service as mqtt
import json
import gvl
import plc
import random
import web_service as ws
import requests
import database as db
from datetime import datetime
import time
# import os
# import local_to_aws_data_sync as syncer

import sys, os
sys.path.append(os.path.join(os.path.dirname(__file__), '..', 'telegram'))
# print(sys.path)
try:
    print("will try to import telegram")
    import telegram_send_message
    print("telegram imported and connected")
except Exception as e:
    print("Telegram Exception:")
    print(e)
    print("telegram exception ended")


web_send_counter=300
web_send_threshold = 300
dbWritten = False

dbAQILastWriteYear = None
dbAQILastWriteMonth = None
dbAQILastWriteDay = None
dbAQILastWriteHour = None
dbAQILastWriteMinute = None

def data_retrieval_repeater():
    global dbWritten
    global web_send_counter
    global web_send_threshold

    global dbAQILastWriteYear
    global dbAQILastWriteMonth
    global dbAQILastWriteDay
    global dbAQILastWriteHour
    global dbAQILastWriteMinute

    while True:
        dt = datetime.now()
        
        # print(web_send_counter)
        
        complete_database_set = []
        field_list = []
        value_list = []

        mqtt_obj = {"device_type" : gvl.parameter_list[0]["device_type"],"items" : []}

        for device_type in gvl.parameter_list:
            data_sendable = {
                "device_type" : device_type["device_type"],
                "data" : {}
                }


            complete_database_data = []
            # aqi_complete_database_data = []

            for controller in gvl.parameter_list[0]["controllers"]:
            

                    # print("==========>",controller['controller_net_id'])
                    # print("Port ======",gvl.controller_port)
                    plcObj = pyads.Connection(controller["controller_net_id"], gvl.controller_port)
                    plcObj.open()
                    # print("PLC OBJ",plcObj)
                
                    for item in controller['items']:
                        # item_table_data = {"meter_id" : item["id"],"meter_name" : item["name"]}
                        item_table_data = {"aq_id" : item["id"],"aq_name" : item["name"]}
                        
                        
       ##################   
                        mqtt_item_data = {"aq_id" : item["id"], "aq_name" : item["name"], "parameters" : {}}
                        item_table_data = {}
                        field_list = []
                        value_list = []

                        for param in item["parameters"]:
                            try:
                                # x = param["default_value"]
                                x = plcObj.read_by_name("GVL_AQI."+param["PLCVariableName"], param["PLCVariableDataType"])
                                # print("x:==>", x) 
                                parameter_data = {param["MQTTVariableName"]: x}

                                # print("Para____data", parameter_data)
                                
                                # Add parameter data to mqtt_item_data["parameters"]
                                # print("@@@@",mqtt_item_data["parameters"][param["MQTTVariableName"]] )
                                mqtt_item_data["parameters"][param["MQTTVariableName"]] = x 
                                
                                if param["dbWrite"] and "columnName" in param:
                                    item_table_data[param["columnName"]] = x
                                    field_list.append(param["columnName"])
                                    value_list.append(x)
                            except Exception as e:
                                print(f"Error reading {param['PLCVariableName']}: {e}")

                        # print("=+=+=>",mqtt_item_data)

       #########################              
   
                        mqtt_obj["items"].append(mqtt_item_data)
                        # print("***--->",mqtt_item_data)

                        if item.get("dbWrite"):
                            complete_database_set.append(item_table_data)
                        # print("mqtttobject==>",mqtt_obj)  
                        data_sendable["data"] = mqtt_obj  

                        complete_database_data.append(item_table_data)
                        # print("Cooomplete=-=-=-=>",mqtt_obj['items'])
            # check_interne7_and_insert(data)  
            if(dt.minute%10==0):
                if(dbWritten==False):
                    db.transfer_and_delete_data(db.local_conn_params, db.cloud_conn_params, db.local_table, db.cloud_table)

                    for meter in mqtt_obj['items']:     
                    # print("$$$$$====>",meter)
                          
                        db.insert_record(meter)
                        dbWritten = True
            else:
                dbWritten = False

            # print("Data==",data_sendable)
            # mqtt.publish(device_type['mqtt_topic'],json.dumps(data_sendable))

            if gvl.sendMqttData == True:
                print("sending one mqtt data")
                mqtt.publish(device_type['mqtt_topic'],json.dumps(data_sendable))
                print("Data==",data_sendable)
                gvl.sendMqttData = False

           
            
        time.sleep(2)

        # threading.Timer(2, data_retrieval_repeater).start()


# if ws.get_zone_data():
plc.check_controller_availability()
mqtt.connect()
data_retrieval_repeater()
input("")


