# src/events.py
from dataclasses import dataclass
from datetime import datetime
from typing import Optional
import json

@dataclass
class Event:
    """
    Dataclass représentant un événement IoT.
    
    Attributes:
        event_id: Identifiant unique de l'événement
        sensor_id: Identifiant du capteur
        site_id: Identifiant du site
        event_time: Timestamp UNIX (epoch seconds)
        temperature_c: Température en degrés Celsius
        humidity_pct: Humidité en pourcentage
        soil_moisture: Humidité du sol (optionnel)
    """
    event_id: str
    sensor_id: str
    site_id: str
    event_time: float  # epoch seconds
    temperature_c: float
    humidity_pct: float
    soil_moisture: Optional[float] = None

    @classmethod
    def from_dict(cls, d: dict) -> "Event":
        """
        Crée un événement à partir d'un dictionnaire.
        
        Args:
            d: Dictionnaire contenant les données de l'événement
            
        Returns:
            Instance d'Event
            
        Raises:
            ValueError: Si le format de la date est invalide
        """
        # Parse ISO datetime string to epoch seconds
        try:
            dt = datetime.fromisoformat(d["event_time"])
            event_time = dt.timestamp()
        except (ValueError, KeyError) as e:
            raise ValueError(f"Invalid event_time format: {d.get('event_time')}") from e
        
        # Handle soil_moisture which can be "N/A", None, or a number
        sm = d.get("soil_moisture")
        if isinstance(sm, str) or sm is None:
            soil_moisture = None
        else:
            try:
                soil_moisture = float(sm)
            except (ValueError, TypeError):
                soil_moisture = None
        
        return cls(
            event_id=d["event_id"],
            sensor_id=d["sensor_id"],
            site_id=d["site_id"],
            event_time=event_time,
            temperature_c=float(d["temperature_c"]),
            humidity_pct=float(d["humidity_pct"]),
            soil_moisture=soil_moisture,
        )
    
    @classmethod
    def from_json(cls, json_str: str) -> "Event":
        """Crée un événement à partir d'une chaîne JSON."""
        return cls.from_dict(json.loads(json_str))
    
    def to_dict(self) -> dict:
        """Convertit l'événement en dictionnaire."""
        return {
            "event_id": self.event_id,
            "sensor_id": self.sensor_id,
            "site_id": self.site_id,
            "event_time": datetime.fromtimestamp(self.event_time).isoformat(),
            "temperature_c": self.temperature_c,
            "humidity_pct": self.humidity_pct,
            "soil_moisture": self.soil_moisture,
        }
    
    def __repr__(self) -> str:
        return f"Event(id={self.event_id}, sensor={self.sensor_id}, time={self.event_time:.0f})"