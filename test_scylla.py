import sys
from cassandra.cluster import Cluster
from cassandra.policies import AddressTranslator


class LocalTranslator(AddressTranslator):
    def translate(self, addr):
        return "127.0.0.1"


print("Python:", sys.version)
try:
    cluster = Cluster(["127.0.0.1"], port=9042, address_translator=LocalTranslator())
    session = cluster.connect()
    print("OK:", session.execute("SELECT release_version FROM system.local").one())
    cluster.shutdown()
except Exception as e:
    print("ПОМИЛКА:", type(e).__name__)
    print(getattr(e, "errors", e))