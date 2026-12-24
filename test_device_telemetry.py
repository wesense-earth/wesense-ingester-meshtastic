"""Battery and voltage are published for environmental nodes only. Run: python test_device_telemetry.py"""

import logging
import time

from meshtastic import mesh_pb2, telemetry_pb2

from meshtastic_ingester import MeshtasticIngester


def ingester(positions):
    """A MeshtasticIngester with the pipeline and disk replaced, recording what it would sign."""
    self = MeshtasticIngester.__new__(MeshtasticIngester)
    self.sent = []
    self.logger = self.ft_logger = logging.getLogger("test")
    self.stats = {"ANZ": {"positions": positions, "device_telemetry": 0, "environmental": 0}}
    self.pending_telemetry = {"ANZ": {}}
    self._save_counter = {}
    self._should_publish_telemetry = lambda region: True
    self._save_cache = self._save_pending_telemetry = lambda *args: None
    self.pipeline = type("P", (), {"process": lambda _, reading: self.sent.append(reading) or True})()
    return self


def send(self, when, **variant):
    data = mesh_pb2.Data(payload=telemetry_pb2.Telemetry(time=when, **variant).SerializeToString())
    self._handle_telemetry("ANZ", "!a", data)
    return [(r["reading_type"], round(r["value"], 2), r["unit"]) for r in self.sent]


now = int(time.time())
battery = {"device_metrics": telemetry_pb2.DeviceMetrics(battery_level=101, voltage=4.2)}
air = {"environment_metrics": telemetry_pb2.EnvironmentMetrics(temperature=20)}
position = {"lat": -37.0, "lon": 175.0}

# never sent environmental readings: nothing
assert send(ingester({}), now, **battery) == []
assert send(ingester({"!a": dict(position)}), now, **battery) == []
# environmental node: both, as sent
assert send(ingester({"!a": dict(position, last_env_time=now - 60)}), now, **battery) == [
    ("battery_level", 101, "%"), ("voltage", 4.2, "V")]
# environmental readings too old: nothing
assert send(ingester({"!a": dict(position, last_env_time=now - 2 * 86400)}), now, **battery) == []
# a battery reading does not count as environmental
node = ingester({"!a": dict(position, last_env_time=now - 60)})
send(node, now, **battery)
assert node.stats["ANZ"]["positions"]["!a"]["last_env_time"] == now - 60
# environmental readings still publish and are tracked
node = ingester({"!a": dict(position)})
assert send(node, now, **air) == [("temperature", 20, "°C")]
assert node.stats["ANZ"]["positions"]["!a"]["last_env_time"] == now
# future timestamps are refused for both
assert send(ingester({"!a": dict(position, last_env_time=now)}), now + 3600, **battery) == []
print("ok")
