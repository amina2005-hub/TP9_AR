# src/source.py
import json
import queue
import threading
import time
import logging
from typing import List, Dict, Optional

logger = logging.getLogger(__name__)

class EventSource:
    """
    Source d'événements qui lit une liste JSON et les envoie dans une queue.
    Simule l'arrivée d'événements avec un délai configurable.
    """
    
    def __init__(self, events_json: List[dict], q: queue.Queue,
                 delay: float = 0.5):
        """
        Args:
            events_json: Liste des événements sous forme de dictionnaires
            q: Queue de sortie
            delay: Délai en secondes entre chaque événement
        """
        self.events = events_json
        self.queue = q
        self.delay = delay
        self._stop = threading.Event()
    
    def run(self) -> None:
        """Exécute la production des événements."""
        for idx, raw in enumerate(self.events):
            if self._stop.is_set():
                logger.info("Source arrêtée prématurément")
                break
            
            try:
                self.queue.put(raw, timeout=1.0)
                logger.info(f"📤 Source: émis {raw['event_id']} ({idx+1}/{len(self.events)})")
            except queue.Full:
                logger.warning(f"Queue pleine, événement {raw['event_id']} pourrait être perdu")
                self.queue.put(raw)  # Attendre indéfiniment
            
            time.sleep(self.delay)
        
        # Envoyer le sentinel pour signaler la fin du flux
        self.queue.put(None)
        logger.info(f"🏁 Source: flux terminé ({len(self.events)} événements, sentinel envoyé)")
    
    def start(self) -> threading.Thread:
        """Démarre la source dans un thread séparé."""
        t = threading.Thread(target=self.run, daemon=True, name="EventSource")
        t.start()
        return t
    
    def stop(self) -> None:
        """Arrête la source."""
        self._stop.set()