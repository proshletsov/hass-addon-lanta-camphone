import atexit
import os
import shutil
import sys
import tempfile
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
ADDON = ROOT / "lanta-cam-proxy"
if str(ADDON) not in sys.path:
    sys.path.insert(0, str(ADDON))

_TEST_DATA = tempfile.mkdtemp(prefix="lanta-test-data-")
atexit.register(shutil.rmtree, _TEST_DATA, ignore_errors=True)
os.environ["LANTA_DATA_DIR"] = _TEST_DATA
os.environ["MQTT_HOST"] = ""
os.environ["LANTA_TOKEN"] = ""
os.environ["LANTA_PHONE"] = ""
os.environ["API_TOKEN"] = ""
os.environ["LANTA_FLAT_ID"] = ""
