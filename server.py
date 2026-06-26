import asyncio
import logging
import random
from datetime import datetime

from asyncua import Server


# =========================================================
# LOGGING CONFIGURATION
# =========================================================




logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(levelname)s - %(message)s"
)

logger = logging.getLogger(__name__)



# =========================================================
# OPC UA SERVER CONFIGURATION
# =========================================================

SERVER_ENDPOINT = "opc.tcp://0.0.0.0:4840/freeopcua/server/"
SERVER_NAME = "TEMP_SENSOR_SERVER"
NAMESPACE_URI = "http://iiot.opcua.project"


# =========================================================
# TEMPERATURE SENSOR CONFIGURATION
# =========================================================

TEMP_BASELINE = 25.0          
TEMP_NOISE = 0.8              

SIM_TEMP_MIN = 10.0
SIM_TEMP_MAX = 45.0


LOW_ALARM_THRESHOLD = 18.0
HIGH_ALARM_THRESHOLD = 30.0

UPDATE_INTERVAL = 2.0         


# =========================================================
# TEMPERATURE SIMULATION FUNCTION
# =========================================================

def simulate_temperature(current: float) -> float:
 

    noise = random.uniform(-TEMP_NOISE, TEMP_NOISE)
    new_temp = current + noise

   
    new_temp = max(SIM_TEMP_MIN, min(SIM_TEMP_MAX, new_temp))

    return round(new_temp, 2)


# =========================================================
# ALARM CHECK FUNCTION
# =========================================================

def check_temperature_status(temperature: float) -> tuple[str, bool]:
    

    if temperature < LOW_ALARM_THRESHOLD:
        return "ALARM - Low Temperature", True

    if temperature > HIGH_ALARM_THRESHOLD:
        return "ALARM - High Temperature", True

    return "OK", False




async def main():
    # -----------------------------------------------------
    # 1. Create and initialize the OPC UA server
    # -----------------------------------------------------

    server = Server()
    await server.init()

    server.set_endpoint(SERVER_ENDPOINT)
    server.set_server_name(SERVER_NAME)

    # -----------------------------------------------------
    # 2. Register custom namespace
    # -----------------------------------------------------

    idx = await server.register_namespace(NAMESPACE_URI)

    logger.info(f"Namespace '{NAMESPACE_URI}' registered with index {idx}")

    # -----------------------------------------------------
    # 3. Create OPC UA address space
    # -----------------------------------------------------

    objects_node = server.nodes.objects

    sensor_folder = await objects_node.add_folder(
        idx,
        "TemperatureSensor"
    )

    logger.info("Created folder: TemperatureSensor")

    temperature_node = await sensor_folder.add_variable(
        idx,
        "Temperature",
        TEMP_BASELINE
    )

    unit_node = await sensor_folder.add_variable(
        idx,
        "Unit",
        "°C"
    )

    status_node = await sensor_folder.add_variable(
        idx,
        "Status",
        "OK"
    )

    alert_node = await sensor_folder.add_variable(
        idx,
        "HighTemperatureAlert",
        False
    )

    last_update_node = await sensor_folder.add_variable(
        idx,
        "LastUpdate",
        ""
    )

    
    await temperature_node.set_writable()

    logger.info("Created OPC UA nodes:")
    logger.info("  - Temperature")
    logger.info("  - Unit")
    logger.info("  - Status")
    logger.info("  - HighTemperatureAlert")
    logger.info("  - LastUpdate")

    # -----------------------------------------------------
    # 4. Start server
    # -----------------------------------------------------

    logger.info("=" * 60)
    logger.info("OPC UA Temperature Sensor Server is RUNNING")
    logger.info(f"Endpoint              : {SERVER_ENDPOINT}")
    logger.info(f"Server name           : {SERVER_NAME}")
    logger.info(f"Namespace             : {NAMESPACE_URI}")
    logger.info(f"Namespace index       : {idx}")
    logger.info(f"Update interval       : {UPDATE_INTERVAL} seconds")
    logger.info(f"Low alarm threshold   : {LOW_ALARM_THRESHOLD} °C")
    logger.info(f"High alarm threshold  : {HIGH_ALARM_THRESHOLD} °C")
    logger.info("Safe range            : 18°C <= temperature <= 30°C")
    logger.info("Press Ctrl+C to stop.")
    logger.info("=" * 60)

    current_temp = TEMP_BASELINE

    async with server:
        while True:
            # -------------------------------------------------
            # 5. Generate new temperature value
            # -------------------------------------------------

            current_temp = simulate_temperature(current_temp)

            # -------------------------------------------------
            # 6. Check alarm status
            # -------------------------------------------------

            status, alert = check_temperature_status(current_temp)

            # -------------------------------------------------
            # 7. Write values to OPC UA variables
            # -------------------------------------------------

            await temperature_node.write_value(current_temp)
            await status_node.write_value(status)
            await alert_node.write_value(alert)
            await last_update_node.write_value(datetime.now().isoformat())

            # -------------------------------------------------
            # 8. Log server-side information
            # -------------------------------------------------

            if alert:
                logger.warning(
                    f"Temperature: {current_temp} °C | "
                    f"Status: {status} | "
                    f"Alert: {alert}"
                )
            else:
                logger.info(
                    f"Temperature: {current_temp} °C | "
                    f"Status: {status} | "
                    f"Alert: {alert}"
                )

            await asyncio.sleep(UPDATE_INTERVAL)




if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Server stopped by user")