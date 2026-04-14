# src/checkpoint.py
import json
import time
import logging
import pathlib
from typing import Optional, Dict, Any
from src.processor import StreamProcessor, WindowState

logger = logging.getLogger(__name__)


class CheckpointManager:
    """Gère la sauvegarde et le chargement des checkpoints."""
    
    def __init__(self, checkpoint_dir: str = "checkpoints",
                 checkpoint_interval: int = 10):
        """
        Args:
            checkpoint_dir: Dossier où stocker les checkpoints
            checkpoint_interval: Intervalle entre checkpoints (secondes)
        """
        self.checkpoint_dir = pathlib.Path(checkpoint_dir)
        self.checkpoint_interval = checkpoint_interval
        self.last_checkpoint_time = 0.0
        self.checkpoint_path = self.checkpoint_dir / "state.json"
        
        # Créer le dossier si nécessaire
        self.checkpoint_dir.mkdir(parents=True, exist_ok=True)
    
    def should_checkpoint(self, current_time: float) -> bool:
        """Vérifie si un checkpoint doit être effectué."""
        return (current_time - self.last_checkpoint_time) >= self.checkpoint_interval
    
    def save(self, processor: StreamProcessor) -> str:
        """
        Sauvegarde l'état du processeur.
        
        Returns:
            Chemin du fichier de checkpoint
        """
        snapshot = processor.get_state_snapshot()
        snapshot["timestamp"] = time.time()
        snapshot["timestamp_iso"] = time.strftime("%Y-%m-%d %H:%M:%S")
        
        # Écrire le checkpoint
        with open(self.checkpoint_path, 'w', encoding='utf-8') as f:
            json.dump(snapshot, f, indent=2, ensure_ascii=False)
        
        self.last_checkpoint_time = time.time()
        logger.info(f"💾 Checkpoint sauvegardé: {self.checkpoint_path} "
                   f"({len(snapshot['state'])} clés d'état, "
                   f"{processor.events_processed} événements)")
        
        return str(self.checkpoint_path)
    
    def load(self, processor: StreamProcessor) -> bool:
        """
        Charge l'état depuis un checkpoint.
        
        Returns:
            True si un checkpoint a été chargé, False sinon
        """
        if not self.checkpoint_path.exists():
            logger.info("📭 Aucun checkpoint trouvé, démarrage à froid")
            return False
        
        try:
            with open(self.checkpoint_path, 'r', encoding='utf-8') as f:
                snapshot = json.load(f)
            
            processor.restore_state(snapshot)
            
            logger.info(f"📀 Checkpoint chargé: {self.checkpoint_path} | "
                       f"Timestamp: {snapshot.get('timestamp_iso', 'inconnu')}")
            return True
            
        except Exception as e:
            logger.error(f"❌ Erreur lors du chargement du checkpoint: {e}")
            return False
    
    def delete(self) -> bool:
        """Supprime le checkpoint."""
        if self.checkpoint_path.exists():
            self.checkpoint_path.unlink()
            logger.info(f"🗑️ Checkpoint supprimé: {self.checkpoint_path}")
            return True
        return False


def save_checkpoint(processor: StreamProcessor, path: str) -> None:
    """Fonction utilitaire pour sauvegarder un checkpoint."""
    snapshot = processor.get_state_snapshot()
    snapshot["timestamp"] = time.time()
    
    pathlib.Path(path).parent.mkdir(parents=True, exist_ok=True)
    with open(path, 'w', encoding='utf-8') as f:
        json.dump(snapshot, f, indent=2)


def load_checkpoint(processor: StreamProcessor, path: str) -> bool:
    """Fonction utilitaire pour charger un checkpoint."""
    p = pathlib.Path(path)
    if not p.exists():
        return False
    
    with open(path, 'r', encoding='utf-8') as f:
        snapshot = json.load(f)
    
    processor.restore_state(snapshot)
    return True