"""Legacy MongoDB persistence helper (currently unused by main.py)."""

import datetime
from typing import Any, List
import pymongo
from pymongo.errors import PyMongoError

from logger_setup import get_logger

_logger = get_logger("database_mongo")
MONGO_URI = "mongodb://localhost:27017/"
MONGO_DB = "octopus"
MONGO_COL = "octopus-server-room-monitoring-log"


def insert_param_record(
    device_id: Any,
    device_name: Any,
    param_id: Any,
    param_name: Any,
    value: Any,
    setpoint_low: Any,
    setpoint_high: Any,
    isAlarm: Any,
) -> Any:
    """Insert a parameter record into local MongoDB."""
    myclient = None
    try:
        myclient = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        mycol = myclient[MONGO_DB][MONGO_COL]
        dt = datetime.datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        mydict = {
            "device_id": device_id,
            "device_name": device_name,
            "param_id": param_id,
            "param_name": param_name,
            "value": value,
            "dt": dt,
            "setpoint_low": setpoint_low,
            "setpoint_high": setpoint_high,
            "isAlarm": isAlarm,
        }
        result = mycol.insert_one(mydict)
        return result.inserted_id
    except PyMongoError as exc:
        _logger.error(f"MongoDB insert failed: {exc}")
        return None
    finally:
        if myclient is not None:
            myclient.close()


def get_all_records() -> List[dict]:
    """Return all records from local MongoDB as a list."""
    myclient = None
    try:
        myclient = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        mycol = myclient[MONGO_DB][MONGO_COL]
        return list(mycol.find())
    except PyMongoError as exc:
        _logger.error(f"MongoDB query failed: {exc}")
        return []
    finally:
        if myclient is not None:
            myclient.close()


def delete_record_by_id(record_id: Any) -> bool:
    """Delete a record by _id from local MongoDB."""
    myclient = None
    try:
        myclient = pymongo.MongoClient(MONGO_URI, serverSelectionTimeoutMS=5000)
        mycol = myclient[MONGO_DB][MONGO_COL]
        mycol.delete_one({"_id": record_id})
        return True
    except PyMongoError as exc:
        _logger.error(f"MongoDB delete failed: {exc}")
        return False
    finally:
        if myclient is not None:
            myclient.close()
