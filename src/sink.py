# src/sink.py
import csv
import json
import logging
import pathlib
from typing import List, Dict, Any
from datetime import datetime

logger = logging.getLogger(__name__)


class DataSink:
    """Gère l'export des résultats (CSV, JSON, rapport)."""
    
    def __init__(self, output_dir: str = "outputs"):
        self.output_dir = pathlib.Path(output_dir)
        self.output_dir.mkdir(parents=True, exist_ok=True)
    
    def export_aggregates_csv(self, aggregates: List[Dict[str, Any]], 
                              filename: str = "aggregates.csv") -> str:
        """Exporte les agrégats au format CSV."""
        if not aggregates:
            logger.warning("Aucun agrégat à exporter")
            return ""
        
        filepath = self.output_dir / filename
        
        # Trier par sensor_id et window_start
        sorted_aggregates = sorted(aggregates, 
                                   key=lambda x: (x['sensor_id'], x['window_start']))
        
        with open(filepath, 'w', newline='', encoding='utf-8') as f:
            writer = csv.DictWriter(f, fieldnames=sorted_aggregates[0].keys())
            writer.writeheader()
            writer.writerows(sorted_aggregates)
        
        logger.info(f"📄 Agrégats exportés: {filepath} ({len(aggregates)} lignes)")
        return str(filepath)
    
    def export_json(self, data: Any, filename: str) -> str:
        """Exporte des données au format JSON."""
        filepath = self.output_dir / filename
        
        with open(filepath, 'w', encoding='utf-8') as f:
            json.dump(data, f, indent=2, ensure_ascii=False, default=str)
        
        logger.info(f"📄 JSON exporté: {filepath}")
        return str(filepath)
    
    def generate_run_report(self, processor, duration_seconds: float,
                           filename: str = "run_report.json") -> str:
        """Génère un rapport d'exécution."""
        throughput = processor.events_processed / max(duration_seconds, 0.01)
        
        report = {
            "run_info": {
                "timestamp": datetime.now().isoformat(),
                "duration_seconds": round(duration_seconds, 2),
                "throughput_events_per_second": round(throughput, 2),
            },
            "processing_stats": {
                "events_processed": processor.events_processed,
                "windows_flushed": len(processor.flushed_windows),
                "late_accepted": len(processor.late_events),
                "dropped": len(processor.dropped_events),
                "remaining_state_keys": len(processor.state),
                "late_percentage": round(
                    len(processor.late_events) / max(processor.events_processed, 1) * 100, 2
                ),
                "dropped_percentage": round(
                    len(processor.dropped_events) / max(processor.events_processed, 1) * 100, 2
                ),
            },
            "watermark_config": {
                "window_size_seconds": processor.window_size,
                "allowed_lateness_seconds": processor.allowed_lateness,
                "watermark_margin_seconds": processor.watermark_margin,
            },
            "final_watermark": {
                "max_event_time": processor.max_event_time,
                "watermark": processor.watermark,
            }
        }
        
        return self.export_json(report, filename)
    
    def export_late_events(self, late_events: List[dict], 
                          filename: str = "late_events.json") -> str:
        """Exporte les événements en retard."""
        if not late_events:
            logger.info("Aucun événement en retard")
            return ""
        return self.export_json(late_events, filename)
    
    def export_dropped_events(self, dropped_events: List[dict],
                             filename: str = "dropped_events.json") -> str:
        """Exporte les événements dropés."""
        if not dropped_events:
            logger.info("Aucun événement dropé")
            return ""
        return self.export_json(dropped_events, filename)