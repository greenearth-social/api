import subprocess
import sys


def test_app_import_does_not_load_anthropic():
    # The anthropic SDK is slow to import on Cloud Run, so it must not delay
    # readiness: the lifespan preloads it in the background instead
    # (greenearth-social/api#689).
    code = "import sys, src.app.main; sys.exit('anthropic' in sys.modules)"
    result = subprocess.run([sys.executable, "-c", code], capture_output=True, text=True)
    assert result.returncode == 0, result.stderr
