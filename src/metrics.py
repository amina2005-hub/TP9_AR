# src/metrics.py
import time
import logging
from collections import deque
from typing import Dict, Any, Optional

logger = logging.getLogger(__name__)


class MetricsCollector:
    """Collecte et affiche les métriques d'observabilité."""
    
    def __init__(self, report_interval_seconds: int = 5):
        """
        Args:
            report_interval_seconds: Intervalle d'affichage des métriques
        """
        self.report_interval = report_interval_seconds
        self.start_time = time.time()
        self.last_report_time = self.start_time
        
        # Latences
        self.latencies: deque = deque(maxlen=10000)
        
        # Débit
        self.last_events_count = 0
        self.last_throughput_time = self.start_time
        
        # État de la queue
        self.backlog_history: deque = deque(maxlen=100)
    
    def record_latency(self, event_time: float) -> None:
        """Enregistre la latence d'un événement (processing_time - event_time)."""
        latency = time.time() - event_time
        self.latencies.append(latency)
    
    def record_backlog(self, queue_size: int) -> None:
        """Enregistre la taille du backlog."""
        self.backlog_history.append(queue_size)
    
    def should_report(self, current_time: float) -> bool:
        """Vérifie si un rapport doit être émis."""
        return (current_time - self.last_report_time) >= self.report_interval
    
    def get_metrics(self, processor, queue_size: int) -> Dict[str, Any]:
        """Calcule toutes les métriques."""
        elapsed = time.time() - self.start_time
        
        # Débit
        throughput = processor.events_processed / max(elapsed, 0.01)
        
        # Latence
        avg_latency = sum(self.latencies) / len(self.latencies) if self.latencies else 0.0
        p95_latency = self._percentile(self.latencies, 95) if self.latencies else 0.0
        p99_latency = self._percentile(self.latencies, 99) if self.latencies else 0.0
        
        # Backlog moyen
        avg_backlog = sum(self.backlog_history) / len(self.backlog_history) if self.backlog_history else 0.0
        
        return {
            "elapsed_seconds": round(elapsed, 1),
            "events_processed": processor.events_processed,
            "throughput_eps": round(throughput, 2),
            "avg_latency_seconds": round(avg_latency, 3),
            "p95_latency_seconds": round(p95_latency, 3),
            "p99_latency_seconds": round(p99_latency, 3),
            "current_backlog": queue_size,
            "avg_backlog": round(avg_backlog, 1),
            "state_keys": len(processor.state),
            "late_events": len(processor.late_events),
            "dropped_events": len(processor.dropped_events),
            "watermark": round(processor.watermark, 1),
            "max_event_time": round(processor.max_event_time, 1),
        }
    
    def report(self, processor, queue_size: int) -> None:
        """Émet un rapport des métriques dans les logs."""
        current_time = time.time()
        
        if not self.should_report(current_time):
            return
        
        metrics = self.get_metrics(processor, queue_size)
        
        logger.info(
            f"📊 [METRICS] "
            f"elapsed={metrics['elapsed_seconds']}s | "
            f"events={metrics['events_processed']} | "
            f"throughput={metrics['throughput_eps']} evt/s | "
            f"latency_avg={metrics['avg_latency_seconds']}s | "
            f"latency_p95={metrics['p95_latency_seconds']}s | "
            f"backlog={metrics['current_backlog']} | "
            f"state_keys={metrics['state_keys']} | "
            f"late={metrics['late_events']} | "
            f"dropped={metrics['dropped_events']}"
        )
        
        # Alertes
        if metrics['current_backlog'] > 20:
            logger.warning(f"⚠️ Backlog élevé: {metrics['current_backlog']} événements en attente")
        
        if metrics['avg_latency_seconds'] > 2.0:
            logger.warning(f"⚠️ Latence élevée: {metrics['avg_latency_seconds']:.1f}s")
        
        if metrics['dropped_events'] > 5:
            logger.warning(f"⚠️ Trop d'événements dropés: {metrics['dropped_events']}")
        
        self.last_report_time = current_time
    
    def _percentile(self, data: deque, p: int) -> float:
        """Calcule le p-ème percentile."""
        if not data:
            return 0.0
        sorted_data = sorted(data)
        index = int(len(sorted_data) * p / 100)
        return sorted_data[min(index, len(sorted_data) - 1)]


class Metrics:
    """Version simplifiée pour la compatibilité avec le main fourni."""
    
    def __init__(self):
        self.start_time = time.time()
        self.latencies: list = []
        self.last_report_time = self.start_time
    
    def record_latency(self, event_time: float):
        self.latencies.append(time.time() - event_time)
        # Garder seulement les 10000 dernières
        if len(self.latencies) > 10000:
            self.latencies = self.latencies[-10000:]
    
    def report(self, processor, q_size: int):
        elapsed = time.time() - self.start_time
        throughput = processor.events_processed / max(elapsed, 0.01)
        avg_lat = sum(self.latencies) / len(self.latencies) if self.latencies else 0
        
        logger.info(
            f"[METRICS] elapsed={elapsed:.1f}s | "
            f"processed={processor.events_processed} | "
            f"throughput={throughput:.1f} evt/s | "
            f"avg_latency={avg_lat:.2f}s | "
            f"backlog={q_size} | "
            f"late={len(processor.late_events)} | "
            f"dropped={len(processor.dropped_events)} | "
            f"state_keys={len(processor.state)}"
        )