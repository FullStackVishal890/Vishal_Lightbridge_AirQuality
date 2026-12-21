"""Legacy MongoDB-to-AWS sync script (currently disabled in main.py)."""

import mysql.connector

from config_loader import ConfigError, load_config
import database_mongo as local_db
import gvl
from logger_setup import get_logger

_logger = get_logger("local_to_aws_data_sync")


def sync_records() -> None:
    """Sync records from local MongoDB to AWS MySQL using credentials from config.json."""
    aws_db = None
    mycursor = None
    try:
        cfg = load_config()
        db_params = dict(cfg.get("aws_sync_database") or cfg["database"])
        db_params.setdefault("connection_timeout", 10)

        aws_db = mysql.connector.connect(**db_params)
        mycursor = aws_db.cursor()

        records = local_db.get_all_records()
        sql = (
            "INSERT INTO server_monitoring "
            "(client_id,zone_id,device_id,device_name,param_id,param_name,"
            "value,dt,setpoint_low,setpoint_high,isAlarm) "
            "VALUES (%s,%s,%s,%s,%s,%s,%s,%s,%s,%s,%s)"
        )

        for x in records:
            record_id = x["_id"]
            val = (
                gvl.client_id,
                gvl.zone_id,
                x["device_id"],
                x["device_name"],
                x["param_id"],
                x["param_name"],
                x["value"],
                x["dt"],
                x["setpoint_low"],
                x["setpoint_high"],
                x["isAlarm"],
            )
            mycursor.execute(sql, val)
            aws_db.commit()
            local_db.delete_record_by_id(record_id)

    except (mysql.connector.Error, ConfigError, KeyError) as err:
        _logger.error(f"Error while syncing MongoDB records to AWS database: {err}")
    finally:
        if mycursor is not None:
            try:
                mycursor.close()
            except Exception:
                pass
        if aws_db is not None:
            try:
                aws_db.close()
            except Exception:
                pass
