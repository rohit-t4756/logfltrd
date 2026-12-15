import json
import warnings
from datetime import datetime, timezone
from pathlib import Path

import joblib
import sklearn


# | ModelPersistence

class ModelPersistence:
    """
    description: Saves and loads the fitted pipeline with joblib, plus a JSON sidecar describing it
    calls: None
    args: model_dir (folder for the model files)
    out: None
    """

    def __init__(self, model_dir):
        self.model_dir = Path(model_dir)

    def _sidecar_path(self, filename):
        """
        description: Path of the JSON sidecar that sits next to a model file
        calls: None
        args: filename (str, model file name)
        out: Path
        """
        return (self.model_dir / filename).with_suffix(".json")

    def save(self, model, filename, metadata):
        """
        description: Write the fitted pipeline and a sidecar with the scikit-learn version and training details
        calls:
            joblib.dump() - persist the whole fitted pipeline (vocabularies, scaler stats, trees)
        args: model (fitted Pipeline), filename (str), metadata (dict of training details)
        out: Path of the saved model
        """
        self.model_dir.mkdir(parents=True, exist_ok=True)
        model_path = self.model_dir / filename
        joblib.dump(model, model_path)

        # Reason: joblib files only load reliably with the scikit-learn version that wrote them
        sidecar = {"sklearn_version": sklearn.__version__, "saved_at": datetime.now(timezone.utc).isoformat(), **metadata}
        self._sidecar_path(filename).write_text(json.dumps(sidecar, indent=2))
        return model_path

    def load(self, filename):
        """
        description: Load a saved pipeline; Warn if it was saved with a different scikit-learn version
        calls: joblib.load() - read the fitted pipeline back
        args: filename (str)
        out: fitted Pipeline
        """
        sidecar_path = self._sidecar_path(filename)
        if sidecar_path.exists():
            saved_version = json.loads(sidecar_path.read_text()).get("sklearn_version")
            if saved_version != sklearn.__version__:
                warnings.warn(f"{filename} was saved with scikit-learn {saved_version}, but {sklearn.__version__} is installed; scores may differ.", UserWarning)
        return joblib.load(self.model_dir / filename)

    def load_metadata(self, filename):
        """
        description: Read the sidecar of a saved model, e.g. for its scoring cut-off
        calls: None
        args: filename (str, model file name)
        out: dict; empty if the model has no sidecar
        """
        sidecar_path = self._sidecar_path(filename)
        # Precaution: Older models may have no sidecar; callers fall back to their defaults
        if not sidecar_path.exists():
            return {}
        return json.loads(sidecar_path.read_text())
