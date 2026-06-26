import asyncio
import csv
import logging
import time
from datetime import datetime
from pathlib import Path
from typing import Any, Dict, Optional

from asyncua import Client


# =========================================================
# LOGGING CONFIGURATION
# =========================================================

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s - %(name)s - %(levelname)s - %(message)s",
)

logger = logging.getLogger(__name__)


# =========================================================
# CLIENT CONFIGURATION
# =========================================================

OPC_UA_ENDPOINT = "opc.tcp://127.0.0.1:4840/freeopcua/server/"
NAMESPACE_URI = "http://iiot.opcua.project"

POLL_INTERVAL = 2.0

DATA_DIR = Path("data")
CSV_FILE = DATA_DIR / "temperature_history.csv"
PLOT_FILE = DATA_DIR / "temperature_plot.png"

LOW_ALARM_THRESHOLD = 18.0
HIGH_ALARM_THRESHOLD = 30.0


# =========================================================
# OPC UA MONITORING CLIENT
# =========================================================

class TemperatureMonitorClient:
    

    def __init__(
        self,
        endpoint: str = OPC_UA_ENDPOINT,
        namespace_uri: str = NAMESPACE_URI,
        poll_interval: float = POLL_INTERVAL,
        csv_file: Path = CSV_FILE,
        plot_file: Path = PLOT_FILE,
    ):
        self.endpoint = endpoint
        self.namespace_uri = namespace_uri
        self.poll_interval = poll_interval
        self.csv_file = csv_file
        self.plot_file = plot_file

        self.client: Optional[Client] = None
        self.namespace_idx: Optional[int] = None
        self.running = False

        self.nodes = {
            "temperature": None,
            "unit": None,
            "status": None,
            "alert": None,
            "last_update": None,
        }

    async def connect(self) -> bool:
       

        try:
            self.client = Client(self.endpoint)
            await self.client.connect()

            logger.info(f"Connected to OPC UA server: {self.endpoint}")

            namespaces = await self.client.get_namespace_array()
            logger.info(f"Available namespaces: {namespaces}")

            return True

        except Exception:
            logger.exception("Failed to connect to OPC UA server")
            return False

    async def find_nodes(self) -> bool:
        

        if self.client is None:
            logger.error("Client is not connected")
            return False

        try:
            namespaces = await self.client.get_namespace_array()

            if self.namespace_uri not in namespaces:
                logger.error(
                    f"Namespace '{self.namespace_uri}' not found. "
                    f"Available namespaces: {namespaces}"
                )
                return False

            self.namespace_idx = namespaces.index(self.namespace_uri)

            logger.info(
                f"Using namespace '{self.namespace_uri}' "
                f"with index {self.namespace_idx}"
            )

            objects_node = self.client.nodes.objects

            sensor_folder = await objects_node.get_child(
                [f"{self.namespace_idx}:TemperatureSensor"]
            )

            self.nodes["temperature"] = await sensor_folder.get_child(
                [f"{self.namespace_idx}:Temperature"]
            )

            self.nodes["unit"] = await sensor_folder.get_child(
                [f"{self.namespace_idx}:Unit"]
            )

            self.nodes["status"] = await sensor_folder.get_child(
                [f"{self.namespace_idx}:Status"]
            )

            self.nodes["alert"] = await sensor_folder.get_child(
                [f"{self.namespace_idx}:HighTemperatureAlert"]
            )

            self.nodes["last_update"] = await sensor_folder.get_child(
                [f"{self.namespace_idx}:LastUpdate"]
            )

            logger.info("Successfully found all temperature sensor nodes")

            return True

        except Exception:
            logger.exception("Failed to find OPC UA nodes")
            return False

    async def read_sensor_data(self) -> Optional[Dict[str, Any]]:
        

        try:
            if not all(self.nodes.values()):
                logger.error("Cannot read data because some nodes are missing")
                return None

            sample_time = datetime.now().isoformat(timespec="seconds")

            temperature = await self.nodes["temperature"].read_value()
            unit = await self.nodes["unit"].read_value()
            status = await self.nodes["status"].read_value()
            alert = await self.nodes["alert"].read_value()
            last_update = await self.nodes["last_update"].read_value()

            return {
                "sample_time": sample_time,
                "temperature": temperature,
                "unit": unit,
                "status": status,
                "alert": alert,
                "server_last_update": last_update,
                "unix_timestamp": time.time(),
            }

        except Exception:
            logger.exception("Failed to read sensor data")
            return None

    def prepare_csv_file(self):
       

        DATA_DIR.mkdir(exist_ok=True)

        if not self.csv_file.exists():
            with self.csv_file.open("w", newline="", encoding="utf-8") as file:
                writer = csv.DictWriter(
                    file,
                    fieldnames=[
                        "sample_time",
                        "temperature",
                        "unit",
                        "status",
                        "alert",
                        "server_last_update",
                        "unix_timestamp",
                    ],
                )
                writer.writeheader()

            logger.info(f"Created CSV file: {self.csv_file}")

    def save_to_csv(self, data: Dict[str, Any]):
        """
        Append one sensor reading to the CSV file.
        """

        with self.csv_file.open("a", newline="", encoding="utf-8") as file:
            writer = csv.DictWriter(
                file,
                fieldnames=[
                    "sample_time",
                    "temperature",
                    "unit",
                    "status",
                    "alert",
                    "server_last_update",
                    "unix_timestamp",
                ],
            )
            writer.writerow(data)

    def create_offline_plot(self):
        

        try:
            import matplotlib.pyplot as plt
            import matplotlib.dates as mdates
        except ImportError:
            logger.error(
                "matplotlib is not installed. Install it with: pip install matplotlib"
            )
            return

        if not self.csv_file.exists():
            logger.warning("No CSV file found. Cannot create plot.")
            return

        times = []
        temperatures = []
        alerts = []

        with self.csv_file.open("r", newline="", encoding="utf-8") as file:
            reader = csv.DictReader(file)

            for row in reader:
                try:
                    sample_time = datetime.fromisoformat(row["sample_time"])
                    temperature = float(row["temperature"])
                    alert = row["alert"].lower() == "true"

                    times.append(sample_time)
                    temperatures.append(temperature)
                    alerts.append(alert)

                except Exception:
                    continue

        if not times:
            logger.warning("No valid data found in CSV. Cannot create plot.")
            return

        plt.figure(figsize=(12, 6))

        plt.plot(times, temperatures, marker="o", label="Temperature")

        plt.axhline(
            LOW_ALARM_THRESHOLD,
            linestyle="--",
            label=f"Low alarm threshold: {LOW_ALARM_THRESHOLD} °C",
        )

        plt.axhline(
            HIGH_ALARM_THRESHOLD,
            linestyle="--",
            label=f"High alarm threshold: {HIGH_ALARM_THRESHOLD} °C",
        )

        alert_times = [
            times[i] for i, is_alert in enumerate(alerts) if is_alert
        ]

        alert_temperatures = [
            temperatures[i] for i, is_alert in enumerate(alerts) if is_alert
        ]

        if alert_times:
            plt.scatter(
                alert_times,
                alert_temperatures,
                marker="x",
                s=80,
                label="Alarm points",
            )

        plt.title("Offline Temperature Analysis")
        plt.xlabel("Time")
        plt.ylabel("Temperature (°C)")
        plt.grid(True)
        plt.legend()

        plt.gca().xaxis.set_major_formatter(mdates.DateFormatter("%H:%M:%S"))
        plt.gcf().autofmt_xdate()

        plt.tight_layout()
        plt.savefig(self.plot_file, dpi=150)
        plt.close()

        logger.info(f"Offline plot saved to: {self.plot_file}")

    async def disconnect(self):
        

        try:
            if self.client:
                await self.client.disconnect()
                logger.info("Disconnected from OPC UA server")

        except Exception:
            logger.exception("Error while disconnecting from OPC UA server")

    async def run(self):
        

        self.prepare_csv_file()

        connected = await self.connect()

        if not connected:
            logger.error("Client stopped because connection failed")
            return

        nodes_found = await self.find_nodes()

        if not nodes_found:
            logger.error("Client stopped because nodes were not found")
            await self.disconnect()
            return

        self.running = True

        logger.info("=" * 60)
        logger.info("Temperature monitoring client is RUNNING")
        logger.info(f"CSV file     : {self.csv_file}")
        logger.info(f"Plot file    : {self.plot_file}")
        logger.info(f"Poll interval: {self.poll_interval} seconds")
        logger.info("Press Ctrl+C to stop and generate offline plot")
        logger.info("=" * 60)

        try:
            while self.running:
                data = await self.read_sensor_data()

                if data:
                    self.save_to_csv(data)

                    temperature = data["temperature"]
                    unit = data["unit"]
                    status = data["status"]
                    alert = data["alert"]

                    if alert:
                        logger.warning(
                            f"{temperature} {unit} | "
                            f"Status: {status} | "
                            f"Alert: {alert}"
                        )
                    else:
                        logger.info(
                            f"{temperature} {unit} | "
                            f"Status: {status} | "
                            f"Alert: {alert}"
                        )

                await asyncio.sleep(self.poll_interval)

        except asyncio.CancelledError:
            logger.info("Monitoring task cancelled")

        finally:
            self.running = False
            await self.disconnect()
            self.create_offline_plot()




async def main():
    monitor = TemperatureMonitorClient()
    await monitor.run()


if __name__ == "__main__":
    try:
        asyncio.run(main())
    except KeyboardInterrupt:
        logger.info("Client stopped by user")