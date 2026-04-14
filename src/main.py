#!/usr/bin/env python3
# src/main.py
"""
Mini Stream Processor IoT - Point d'entrée principal
Traite des événements IoT avec fenêtres tumbling, keyed state, watermark et checkpoint.
"""

import queue
import time
import json
import logging
import pathlib
import sys
import signal

# Ajouter le répertoire parent au path si nécessaire
sys.path.insert(0, str(pathlib.Path(__file__).parent.parent))

from src.events import Event
from src.source import EventSource
from src.processor import StreamProcessor
from src.checkpoint import CheckpointManager
from src.sink import DataSink
from src.metrics import Metrics

# ============================================================
# Configuration
# ============================================================
WINDOW_SIZE_SECONDS = 60
ALLOWED_LATENESS_SECONDS = 120
CHECKPOINT_INTERVAL_SECONDS = 10
QUEUE_MAXSIZE = 50
WATERMARK_MARGIN_SECONDS = 5.0
SOURCE_DELAY_SECONDS = 0.3  # Délai entre événements simulés

# Chemins
DATA_FILE = pathlib.Path("data/events.json")
CHECKPOINT_DIR = pathlib.Path("checkpoints")
OUTPUT_DIR = pathlib.Path("outputs")
LOG_DIR = pathlib.Path("logs")

# ============================================================
# Configuration du logging
# ============================================================
def setup_logging():
    """Configure les logs fichier et console."""
    LOG_DIR.mkdir(exist_ok=True)
    
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s | %(levelname)-8s | %(name)s | %(message)s',
        datefmt='%Y-%m-%d %H:%M:%S',
        handlers=[
            logging.FileHandler(LOG_DIR / "stream_processor.log", encoding='utf-8'),
            logging.StreamHandler(sys.stdout)
        ]
    )
    
    # Réduire le bruit de certains modules
    logging.getLogger('urllib3').setLevel(logging.WARNING)


# ============================================================
# Chargement des données
# ============================================================
def load_events_data() -> list[dict]:
    """Charge les événements depuis le fichier JSON."""
    if not DATA_FILE.exists():
        # Données par défaut si le fichier n'existe pas
        default_data = [
            {"event_id": "evt-001", "sensor_id": "sensor_A", "site_id": "site_1",
             "event_time": "2025-06-01T10:00:05", "temperature_c": 22.5, "humidity_pct": 65.0, "soil_moisture": 0.42},
            {"event_id": "evt-002", "sensor_id": "sensor_B", "site_id": "site_1",
             "event_time": "2025-06-01T10:00:12", "temperature_c": 19.3, "humidity_pct": 70.2, "soil_moisture": 0.51},
            {"event_id": "evt-003", "sensor_id": "sensor_A", "site_id": "site_1",
             "event_time": "2025-06-01T10:00:35", "temperature_c": 23.1, "humidity_pct": 64.8, "soil_moisture": 0.40},
            {"event_id": "evt-004", "sensor_id": "sensor_C", "site_id": "site_2",
             "event_time": "2025-06-01T10:00:48", "temperature_c": 25.0, "humidity_pct": 55.0, "soil_moisture": 0.35},
            {"event_id": "evt-005", "sensor_id": "sensor_A", "site_id": "site_1",
             "event_time": "2025-06-01T10:01:10", "temperature_c": 22.8, "humidity_pct": 66.1, "soil_moisture": 0.43},
            {"event_id": "evt-006", "sensor_id": "sensor_B", "site_id": "site_1",
             "event_time": "2025-06-01T10:01:25", "temperature_c": 19.8, "humidity_pct": 69.5, "soil_moisture": 0.50},
            {"event_id": "evt-007", "sensor_id": "sensor_A", "site_id": "site_1",
             "event_time": "2025-06-01T10:00:15", "temperature_c": 22.2, "humidity_pct": 65.5, "soil_moisture": 0.41},
            {"event_id": "evt-008", "sensor_id": "sensor_C", "site_id": "site_2",
             "event_time": "2025-06-01T10:01:40", "temperature_c": 24.5, "humidity_pct": 56.0, "soil_moisture": 0.36},
            {"event_id": "evt-009", "sensor_id": "sensor_B", "site_id": "site_1",
             "event_time": "2025-06-01T10:00:08", "temperature_c": 19.0, "humidity_pct": 71.0, "soil_moisture": 0.52},
            {"event_id": "evt-010", "sensor_id": "sensor_A", "site_id": "site_1",
             "event_time": "2025-06-01T10:02:05", "temperature_c": 23.5, "humidity_pct": 63.0, "soil_moisture": 0.39},
            {"event_id": "evt-011", "sensor_id": "sensor_B", "site_id": "site_1",
             "event_time": "2025-06-01T09:55:00", "temperature_c": 18.0, "humidity_pct": 72.0, "soil_moisture": 0.55},
            {"event_id": "evt-012", "sensor_id": "sensor_C", "site_id": "site_2",
             "event_time": "2025-06-01T10:02:30", "temperature_c": 25.2, "humidity_pct": 54.5, "soil_moisture": "N/A"},
            {"event_id": "evt-013", "sensor_id": "sensor_A", "site_id": "site_1",
             "event_time": "2025-06-01T10:02:55", "temperature_c": 22.0, "humidity_pct": 67.0, "soil_moisture": 0.44},
        ]
        # Sauvegarder les données par défaut
        DATA_FILE.parent.mkdir(exist_ok=True)
        with open(DATA_FILE, 'w', encoding='utf-8') as f:
            json.dump(default_data, f, indent=2)
        return default_data
    
    with open(DATA_FILE, 'r', encoding='utf-8') as f:
        return json.load(f)


# ============================================================
# Flush final des fenêtres restantes
# ============================================================
def final_flush(processor: StreamProcessor) -> None:
    """Flushe toutes les fenêtres restantes à la fin du traitement."""
    logger = logging.getLogger("main.flush")
    
    for (sensor_id, wk), ws in list(processor.state.items()):
        record = {
            "sensor_id": sensor_id,
            "window_start": wk,
            "window_start_iso": time.strftime("%Y-%m-%d %H:%M:%S", time.localtime(wk)),
            "window_end": wk + processor.window_size,
            "window_end_iso": time.strftime("%Y-%m-%d %H:%M:%S", 
                                           time.localtime(wk + processor.window_size)),
            **ws.to_dict()
        }
        processor.flushed_windows.append(record)
        logger.debug(f"Final flush: {sensor_id} window {wk}")
    
    processor.state.clear()
    logger.info(f"Flush final: {len(processor.flushed_windows)} fenêtres au total")


# ============================================================
# Fonction principale
# ============================================================
def main():
    """Point d'entrée principal."""
    # Configuration
    setup_logging()
    logger = logging.getLogger("main")
    
    # Créer les dossiers nécessaires
    for directory in [OUTPUT_DIR, CHECKPOINT_DIR, LOG_DIR, DATA_FILE.parent]:
        directory.mkdir(exist_ok=True)
    
    logger.info("=" * 60)
    logger.info("🚀 Mini Stream Processor IoT - Démarrage")
    logger.info("=" * 60)
    logger.info(f"Configuration: window={WINDOW_SIZE_SECONDS}s, "
               f"lateness={ALLOWED_LATENESS_SECONDS}s, "
               f"watermark_margin={WATERMARK_MARGIN_SECONDS}s")
    
    # Charger les données
    events_raw = load_events_data()
    logger.info(f"📦 {len(events_raw)} événements chargés depuis {DATA_FILE}")
    
    # Initialiser les composants
    event_queue = queue.Queue(maxsize=QUEUE_MAXSIZE)
    processor = StreamProcessor(
        window_size=WINDOW_SIZE_SECONDS,
        allowed_lateness=ALLOWED_LATENESS_SECONDS,
        watermark_margin=WATERMARK_MARGIN_SECONDS
    )
    checkpoint_manager = CheckpointManager(
        checkpoint_dir=str(CHECKPOINT_DIR),
        checkpoint_interval=CHECKPOINT_INTERVAL_SECONDS
    )
    sink = DataSink(str(OUTPUT_DIR))
    metrics = Metrics()
    
    # Tentative de reprise depuis checkpoint
    checkpoint_loaded = checkpoint_manager.load(processor)
    if checkpoint_loaded:
        logger.info("🔄 Reprise depuis checkpoint")
    else:
        logger.info("✨ Démarrage à froid")
    
    # Lancer la source
    source = EventSource(events_raw, event_queue, delay=SOURCE_DELAY_SECONDS)
    source_thread = source.start()
    
    # Variables de contrôle
    start_time = time.time()
    running = True
    
    # Handler pour Ctrl+C
    def signal_handler(sig, frame):
        nonlocal running
        logger.info("🛑 Signal d'arrêt reçu, fermeture gracieuse...")
        running = False
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # Boucle principale de traitement
    logger.info("▶️ Début du traitement des événements...")
    
    while running:
        try:
            # Récupérer un événement avec timeout
            raw = event_queue.get(timeout=1.0)
        except queue.Empty:
            # Vérifier si la source est terminée
            if not source_thread.is_alive():
                logger.info("Source terminée, plus d'événements à traiter")
                break
            continue
        
        # Fin du flux
        if raw is None:
            logger.info("🏁 Sentinel reçu, fin du flux nominal")
            break
        
        # Traiter l'événement
        try:
            event = Event.from_dict(raw)
            status = processor.process_event(event)
            metrics.record_latency(event.event_time)
            
            # Flusher les fenêtres fermées
            processor.flush_closed_windows()
            
            # Métriques
            metrics.report(processor, event_queue.qsize())
            
            # Checkpoint périodique
            if checkpoint_manager.should_checkpoint(time.time()):
                checkpoint_manager.save(processor)
                
        except Exception as e:
            logger.error(f"❌ Erreur lors du traitement de {raw.get('event_id', 'unknown')}: {e}")
            continue
    
    # Flush final des fenêtres restantes
    final_flush(processor)
    
    # Sauvegarder le checkpoint final
    checkpoint_manager.save(processor)
    
    # Calculer la durée
    duration = time.time() - start_time
    
    # Exporter les résultats
    logger.info("📁 Export des résultats...")
    
    sink.export_aggregates_csv(processor.flushed_windows, "aggregates.csv")
    sink.export_late_events(processor.late_events, "late_events.json")
    sink.export_dropped_events(processor.dropped_events, "dropped_events.json")
    sink.generate_run_report(processor, duration, "run_report.json")
    
    # Résumé final
    logger.info("=" * 60)
    logger.info("📊 RÉSUMÉ FINAL")
    logger.info("=" * 60)
    logger.info(f"  Événements traités:   {processor.events_processed}")
    logger.info(f"  Fenêtres flushées:    {len(processor.flushed_windows)}")
    logger.info(f"  Événements en retard: {len(processor.late_events)}")
    logger.info(f"  Événements dropés:    {len(processor.dropped_events)}")
    logger.info(f"  Durée totale:         {duration:.2f} secondes")
    logger.info(f"  Débit moyen:          {processor.events_processed / duration:.2f} evt/s")
    logger.info(f"  Watermark final:      {time.strftime('%H:%M:%S', time.localtime(processor.watermark))}")
    logger.info("=" * 60)
    logger.info("✅ Pipeline terminé avec succès")
    
    return 0


# ============================================================
# Point d'entrée
# ============================================================
if __name__ == "__main__":
    sys.exit(main())