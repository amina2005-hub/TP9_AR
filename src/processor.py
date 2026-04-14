# src/processor.py
import queue
import logging
import time
from dataclasses import dataclass, field
from typing import Dict, Tuple, Optional, List, Any
from src.events import Event

logger = logging.getLogger(__name__)


@dataclass
class WindowState:
    """État agrégé pour une fenêtre et un capteur."""
    count: int = 0
    sum_temp: float = 0.0
    sum_humidity: float = 0.0
    min_temp: float = float('inf')
    max_temp: float = float('-inf')
    
    def update(self, event: Event) -> None:
        """Met à jour l'état avec un nouvel événement."""
        self.count += 1
        self.sum_temp += event.temperature_c
        self.sum_humidity += event.humidity_pct
        self.min_temp = min(self.min_temp, event.temperature_c)
        self.max_temp = max(self.max_temp, event.temperature_c)
    
    @property
    def avg_temp(self) -> float:
        return self.sum_temp / self.count if self.count else 0.0
    
    @property
    def avg_humidity(self) -> float:
        return self.sum_humidity / self.count if self.count else 0.0
    
    def to_dict(self) -> dict:
        """Convertit l'état en dictionnaire sérialisable."""
        return {
            "count": self.count,
            "sum_temp": round(self.sum_temp, 2),
            "sum_humidity": round(self.sum_humidity, 2),
            "min_temp": round(self.min_temp if self.min_temp != float('inf') else 0, 2),
            "max_temp": round(self.max_temp if self.max_temp != float('-inf') else 0, 2),
            "avg_temp": round(self.avg_temp, 2),
            "avg_humidity": round(self.avg_humidity, 2),
        }


class StreamProcessor:
    """
    Processeur de flux avec état partitionné (keyed state).
    Gère les fenêtres tumbling, le watermark et la politique de lateness.
    """
    
    def __init__(self, window_size: int = 60,
                 allowed_lateness: int = 120,
                 watermark_margin: float = 5.0):
        """
        Args:
            window_size: Taille des fenêtres en secondes
            allowed_lateness: Tolérance de retard en secondes
            watermark_margin: Marge de sécurité pour le watermark (secondes)
        """
        self.window_size = window_size
        self.allowed_lateness = allowed_lateness
        self.watermark_margin = watermark_margin
        
        # État partitionné: (sensor_id, window_start) -> WindowState
        self.state: Dict[Tuple[str, int], WindowState] = {}
        
        # Métriques
        self.max_event_time: float = 0.0
        self.events_processed: int = 0
        
        # Traçabilité
        self.late_events: List[dict] = []
        self.dropped_events: List[dict] = []
        self.flushed_windows: List[dict] = []
    
    @property
    def watermark(self) -> float:
        """
        Watermark courant = max_event_time - marge.
        Les fenêtres se fermant avant watermark sont considérées complètes.
        """
        return self.max_event_time - self.watermark_margin
    
    def _window_key(self, event_time: float) -> int:
        """Calcule le début de la fenêtre pour un timestamp donné."""
        return int(event_time // self.window_size) * self.window_size
    
    def process_event(self, event: Event) -> str:
        """
        Traite un événement: met à jour l'état et applique la politique de lateness.
        
        Returns:
            "ok", "late-accepted", ou "dropped"
        """
        self.events_processed += 1
        wk = self._window_key(event.event_time)
        window_end = wk + self.window_size
        
        # Mettre à jour le max_event_time
        self.max_event_time = max(self.max_event_time, event.event_time)
        
        # Vérifier le retard
        if self.watermark > window_end:
            lateness = self.watermark - window_end
            if lateness > self.allowed_lateness:
                # Trop tard: événement dropé
                self.dropped_events.append({
                    "event_id": event.event_id,
                    "sensor_id": event.sensor_id,
                    "event_time": event.event_time,
                    "window_end": window_end,
                    "watermark": self.watermark,
                    "lateness_seconds": round(lateness, 1),
                    "reason": "too-late"
                })
                logger.warning(f"❌ DROPPED {event.event_id} | "
                              f"lateness={lateness:.1f}s > {self.allowed_lateness}s")
                return "dropped"
            else:
                # En retard mais accepté
                self.late_events.append({
                    "event_id": event.event_id,
                    "sensor_id": event.sensor_id,
                    "event_time": event.event_time,
                    "window_end": window_end,
                    "watermark": self.watermark,
                    "lateness_seconds": round(lateness, 1),
                    "reason": "late-accepted"
                })
                logger.info(f"⚠️ LATE-ACCEPTED {event.event_id} | "
                           f"lateness={lateness:.1f}s")
        
        # Mettre à jour l'état partitionné
        key = (event.sensor_id, wk)
        if key not in self.state:
            self.state[key] = WindowState()
        self.state[key].update(event)
        
        return "ok"
    
    def flush_closed_windows(self) -> List[dict]:
        """
        Flushe toutes les fenêtres dont window_end <= watermark.
        
        Returns:
            Liste des agrégats flushés
        """
        flushed = []
        keys_to_delete = []
        
        for (sensor_id, wk), ws in self.state.items():
            window_end = wk + self.window_size
            if self.watermark >= window_end:
                record = {
                    "sensor_id": sensor_id,
                    "window_start": wk,
                    "window_start_iso": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(wk)),
                    "window_end": window_end,
                    "window_end_iso": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(window_end)),
                    **ws.to_dict()
                }
                flushed.append(record)
                self.flushed_windows.append(record)
                keys_to_delete.append((sensor_id, wk))
                logger.debug(f"📊 FLUSH window {sensor_id} [{wk}->{window_end}] | "
                            f"count={ws.count}, avg_temp={ws.avg_temp:.1f}°C")
        
        # Supprimer les fenêtres flushées de l'état
        for key in keys_to_delete:
            del self.state[key]
        
        return flushed
    
    def get_state_snapshot(self) -> dict:
        """Capture l'état complet pour le checkpoint."""
        state_serializable = {}
        for (sensor_id, wk), ws in self.state.items():
            key_str = f"{sensor_id}|{wk}"
            state_serializable[key_str] = ws.to_dict()
        
        return {
            "state": state_serializable,
            "max_event_time": self.max_event_time,
            "events_processed": self.events_processed,
            "window_size": self.window_size,
            "allowed_lateness": self.allowed_lateness,
            "watermark_margin": self.watermark_margin,
        }
    
    def restore_state(self, snapshot: dict) -> None:
        """Restaure l'état depuis un checkpoint."""
        self.max_event_time = snapshot.get("max_event_time", 0.0)
        self.events_processed = snapshot.get("events_processed", 0)
        self.window_size = snapshot.get("window_size", self.window_size)
        self.allowed_lateness = snapshot.get("allowed_lateness", self.allowed_lateness)
        self.watermark_margin = snapshot.get("watermark_margin", self.watermark_margin)
        
        self.state.clear()
        for key_str, ws_dict in snapshot.get("state", {}).items():
            parts = key_str.split("|")
            if len(parts) == 2:
                sensor_id, wk = parts[0], int(float(parts[1]))
                ws = WindowState()
                ws.count = ws_dict.get("count", 0)
                ws.sum_temp = ws_dict.get("sum_temp", 0.0)
                ws.sum_humidity = ws_dict.get("sum_humidity", 0.0)
                ws.min_temp = ws_dict.get("min_temp", float('inf'))
                ws.max_temp = ws_dict.get("max_temp", float('-inf'))
                self.state[(sensor_id, wk)] = ws
        
        logger.info(f"✅ État restauré: {len(self.state)} clés, "
                   f"{self.events_processed} événements déjà traités")