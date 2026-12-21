import pyads

from config_loader import ConfigError, load_config
from logger_setup import get_logger

_logger = get_logger("gvl")

client_id = 15
location_id = 7
zone_id = 11
zone_name = ''

sendMqttData = False
controller_port = 851  # use 801 for tc2, use 851 for tc3
plc_val_prefix = '.'  # use . for tc2, use .GVL for tc3

try:
    config = load_config()
except ConfigError as exc:
    _logger.critical(str(exc))
    raise

_plc_cfg = config.get("plc", {})
controller_port = int(_plc_cfg.get("controller_port", controller_port))
plc_val_prefix = str(_plc_cfg.get("plc_val_prefix", plc_val_prefix))

# ============================================================
# MQTT CONFIGURATION
# ============================================================

mqtt_broker_details = config["mqtt"]
_logger.info("Configuration loaded successfully")
  



parameter_list = [
    {
        "device_type" : "airQuality",
        "mqtt_topic" : "lightbridgeAirQuality",
        "table" : "lightbridge_air_quality",
        "frequency" : 3600,
        "counter" : 0,
        "controllers" : [
            {      
                # GND floor crisil
                "controller_name": "CRISIL-AQI-GROUND-FLOOR-CX",
                "controller_net_id": '192.168.20.52.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items" : [
                    {
                        "id" : "aq1",
                        "name" : "FLOOR GROUND CRISIL",
                        "parameters" : [
                            
                            {
                                "PLCVariableName" : "cr_gnd_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "cr_gnd_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "cr_gnd_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "cr_gnd_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "cr_gnd_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "cr_gnd_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                            
                        
                }]
            },
            # end of 1st controller 


            {
                # gnd floor plc  non-crisel
                "controller_name": "GROUND-FLOOR-NON-CRISIL-CX",
                "controller_net_id": '192.168.20.63.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items" : [
                    
                    {
                        "id" : "aq2",
                        "name" : "FLOOR GROUND NON-CRISIL",
                        "parameters" : [
                            
                            {
                                "PLCVariableName" : "gnd_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "gnd_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "gnd_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "gnd_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "gnd_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "gnd_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                             
                        
                           
                        
                    },
                    {
                        "id" : "aq3",
                        "name" : "FLOOR GROUND LIFT LOBBY NON-CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "gnd_ll_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "gnd_ll_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "gnd_ll_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "gnd_ll_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "gnd_ll_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "gnd_ll_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    
                    
                ]
            },#end 2ND controller



            {
                # 2ND floor plc 2,4 ,6 8 floor  non-crisel
                "controller_name": "2ND-FLOOR-AQI-CX",
                "controller_net_id": '192.168.20.66.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items" : [
                    
                    {
                        
                        "id" : "aq4",
                        "name" : "FLOOR 2 NON-CRISIL",
                        "parameters" : [
                            
                            {
                                "PLCVariableName" : "floor2_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor2_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor2_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor2_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor2_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor2_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                             
                        
                           
                        
                    },
                    {
                        "id" : "aq5",
                        "name" : "FLOOR 4 NON-CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor4_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor4_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor4_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor4_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor4_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor4_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    {
                        "id" : "aq6",
                        "name" : "FLOOR 6 NON-CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor6_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor6_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor6_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor6_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor6_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor6_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    {
                        "id" : "aq7",
                        "name" : "FLOOR 8 NON-CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor8_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor8_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor8_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor8_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor8_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor8_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    
                    
                ]
            },#end 3RD controller




            {
                # 3RD floor plc 3,5 ,7 ,9 floor  non-crisel
                "controller_name": "3RD-FLOOR-AQI-PLC-CX",
                "controller_net_id": '192.168.20.67.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items" : [
                    
                    {
                        "id" : "aq8",
                        "name" : "FLOOR 3 NON-CRISIL",
                        "parameters" : [
                            
                            {
                                "PLCVariableName" : "floor3_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor3_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor3_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor3_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor3_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor3_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                             
                        
                           
                        
                    },
                    {
                        "id" : "aq9",
                        "name" : "FLOOR 5 NON-CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor5_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor5_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor5_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor5_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor5_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor5_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    {
                        "id" : "aq10",
                        "name" : "FLOOR 7 NON-CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor7_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor7_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor7_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor7_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor7_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor7_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    {
                        "id" : "aq11",
                        "name" : "FLOOR 9 NON-CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor9_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor9_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor9_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor9_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor9_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor9_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    
                    
                ]
            },#end 4TH controller



            {
                # 10TH floor plc 10,11 ,12 ,13,14,15 floor  non-crisel
                "controller_name": "10THFLR-CRISIL-PLC",
                "controller_net_id": '192.168.20.51.1.1',
                "dbWrite" : True,
                "controllerObj": None,
                "items" : [
                    
                    {
                        "id" : "aq12",
                        "name" : "FLOOR 10 CRISIL",
                        "parameters" : [
                           
                            {
                                "PLCVariableName" : "floor10_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor10_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor10_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor10_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor10_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor10_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                             
                        
                           
                        
                    },
                    {
                        "id" : "aq13",
                        "name" : "FLOOR 11 CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor11_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor11_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor11_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor11_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor11_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor11_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    {
                        "id" : "aq14",
                        "name" : "FLOOR 12 CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor12_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor12_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor12_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor12_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor12_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor12_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    {
                        "id" : "aq15",
                        "name" : "FLOOR 13 CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor13_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor13_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor13_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor13_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor13_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor13_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    {
                        "id" : "aq16",
                        "name" : "FLOOR 14 CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor14_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor14_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor14_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor14_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor14_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor14_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    {
                        "id" : "aq17",
                        "name" : "FLOOR 15 CRISIL",
                        "parameters" : [
                            {
                                "PLCVariableName" : "floor15_temp",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "temp",
                                "columnName" : "temp",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":20
                            },
                            {
                                "PLCVariableName" : "floor15_rh",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "rh",
                                "columnName" : "rh",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":21
                            },
                            {
                                "PLCVariableName" : "floor15_co2",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "co2",
                                "columnName" : "co2",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":22
                            },
                            {
                                "PLCVariableName" : "floor15_pm25",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm25",
                                "columnName" : "p25",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":23
                            },
                            {
                                "PLCVariableName" : "floor15_pm10",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "pm10",
                                "columnName" : "pm10",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":24
                            },
                            {
                                "PLCVariableName" : "floor15_tvoc",
                                "PLCVariableDataType" : pyads.PLCTYPE_REAL,
                                "MQTTVariableName" : "tvoc",
                                "columnName" : "tvoc",
                                #"columnName": "sensor_value",
                                "lastValue" : 0,
                                "dbWrite":True,
                                #"default_value":25
                            }]
                       
                    },
                    
                    
                ]
            },#end 5TH controller
            
        ]
    }
        ]



pyads_datatype_map = {
    'REAL' : pyads.PLCTYPE_REAL,
    'BOOL' : pyads.PLCTYPE_BOOL
}

_net_id_overrides = {
    c["controller_name"]: c["controller_net_id"]
    for c in _plc_cfg.get("controllers", [])
    if "controller_name" in c and "controller_net_id" in c
}
if _net_id_overrides:
    for _dt in parameter_list:
        for _ctrl in _dt.get("controllers", []):
            _name = _ctrl.get("controller_name")
            if _name in _net_id_overrides:
                _ctrl["controller_net_id"] = _net_id_overrides[_name]

previous_temperature_reading = 0
temperature_difference_trigger = 0.005
fan_trigger_temperature = 30
fan_mode = 0 #0- auto,1-manual
fan_status=0