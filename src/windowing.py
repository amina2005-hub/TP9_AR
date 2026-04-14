# src/windowing.py
from datetime import datetime
from typing import List, Tuple, Dict, Any
from collections import defaultdict
import math

class TumblingWindow:
    """
    Fenêtre tumbling (sans chevauchement) de taille fixe.
    Chaque événement appartient à exactement une fenêtre.
    """
    
    def __init__(self, size_seconds: int = 60):
        self.size_seconds = size_seconds
        self.windows: Dict[int, List[Any]] = defaultdict(list)
    
    def get_window_key(self, timestamp: float) -> int:
        """
        Calcule la clé de la fenêtre pour un timestamp donné.
        
        Args:
            timestamp: Timestamp UNIX en secondes
            
        Returns:
            Début de la fenêtre (timestamp aligné)
        """
        return int(timestamp // self.size_seconds) * self.size_seconds
    
    def add_event(self, event, timestamp: float) -> None:
        """Ajoute un événement à sa fenêtre."""
        key = self.get_window_key(timestamp)
        self.windows[key].append(event)
    
    def get_closed_windows(self, watermark: float) -> List[Tuple[int, List[Any]]]:
        """
        Récupère les fenêtres fermées (celles dont la fin <= watermark).
        
        Args:
            watermark: Timestamp jusqu'auquel le flux est considéré complet
            
        Returns:
            Liste de tuples (window_key, événements)
        """
        current_window = self.get_window_key(watermark)
        closed_windows = []
        
        for window_key in list(self.windows.keys()):
            window_end = window_key + self.size_seconds
            if window_end <= watermark:
                closed_windows.append((window_key, self.windows.pop(window_key)))
        
        return closed_windows


class SlidingWindow:
    """
    Fenêtre glissante (sliding) avec taille et pas configurables.
    Les fenêtres se chevauchent : chaque événement appartient à plusieurs fenêtres.
    """
    
    def __init__(self, size_seconds: int = 60, slide_seconds: int = 10):
        """
        Args:
            size_seconds: Taille de la fenêtre
            slide_seconds: Pas de décalage entre deux fenêtres
        """
        self.size_seconds = size_seconds
        self.slide_seconds = slide_seconds
        self.events: List[Tuple[float, Any]] = []  # (timestamp, event)
    
    def add_event(self, event, timestamp: float) -> None:
        """Ajoute un événement et nettoie les anciens."""
        self.events.append((timestamp, event))
        
        # Nettoyer les événements trop vieux (au-delà de size_seconds)
        cutoff = timestamp - self.size_seconds
        self.events = [(ts, e) for ts, e in self.events if ts >= cutoff]
    
    def get_window_keys(self, timestamp: float) -> List[int]:
        """
        Calcule toutes les clés de fenêtre auxquelles appartient un timestamp.
        
        Args:
            timestamp: Timestamp UNIX en secondes
            
        Returns:
            Liste des débuts de fenêtre
        """
        keys = []
        # Première fenêtre qui pourrait contenir ce timestamp
        last_start = int(timestamp // self.slide_seconds) * self.slide_seconds
        
        # On remonte jusqu'à la fenêtre la plus ancienne qui contient timestamp
        for offset in range(self.size_seconds // self.slide_seconds):
            start = last_start - offset * self.slide_seconds
            if start <= timestamp < start + self.size_seconds:
                keys.append(start)
        
        return keys
    
    def get_all_windows(self, current_time: float) -> List[Tuple[int, List[Any]]]:
        """
        Récupère toutes les fenêtres actives.
        
        Args:
            current_time: Timestamp courant
            
        Returns:
            Liste de tuples (window_start, événements)
        """
        windows = {}
        last_start = int(current_time // self.slide_seconds) * self.slide_seconds
        
        for window_start in range(last_start - self.size_seconds, last_start + self.slide_seconds, self.slide_seconds):
            window_end = window_start + self.size_seconds
            window_events = [e for ts, e in self.events if window_start <= ts < window_end]
            if window_events:
                windows[window_start] = window_events
        
        return sorted(windows.items())