#!/usr/bin/env python3

import typing
from abc import ABC, abstractmethod

# définit l'interface commune de traitement
# définit les méthodes que les sous classes vont implémenter
class Dataprocessor(ABC):

    # vérifie si data correspond au type accepté par le processeur
    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    # fait entrer et transforme les données valides
    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    # récupère la donnée la plus ancienne (index 0 d'une liste)
    # la retire et renvoie (rang, valeur_str)
    def output(self) -> tuple[int, str]:
        return xxx


# stock les données séparemment, avant extraction par output
class NumericProcessor(Dataprocessor):
    def __init__()

# traite un type de data
class TextProcessor(Dataprocessor):

# traite un type de data
class LogProcessor(Dataprocessor):

