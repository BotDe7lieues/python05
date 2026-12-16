#!/usr/bin/env python3

from typing import Any
from abc import ABC, abstractmethod


# définit l'interface commune de traitement
# définit les méthodes que les sous classes vont implémenter
class Dataprocessor(ABC):
    def __init__(self):
        self._queue: list[str] = []
        self._extracted: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    @abstractmethod
    def output(self) -> tuple[int, str]:
        pass

# stock les données séparemment, avant extraction par output
class NumericProcessor(Dataprocessor):
    def __init__(self) -> None:
        super().__init__()

    # vérifie si data correspond au type accepté par le processeur
    def validate(self, data: Any) -> bool:
        # isinstance(object, type)
        # obligée de comparer à bool car c'est un cas particulier
        # il va être lu comme int mais je n'en veux pas
        if isinstance(data, bool):
            return False
        # mtn je peux comparer :P et isinstance retourne un bool
        if isinstance(data, (int, float)):
            return True
        if isinstance(data, list):
            if not data:
                return False
            for item in data:  # pyright: ignore[reportUnknownVariableType]
                if isinstance(item, bool) or not isinstance(item, (float, int)):
                    return False
            return True
        return False


    # fait entrer et transforme les données valides
    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Improper numeric data")
        elif isinstance(data, (int, float)):
            self._queue.append(str(data))
        elif isinstance(data, list):
            for element in data: 
                self._queue.append(str(element))


    # récupère la donnée la plus ancienne (index 0 d'une liste)
    # la retire et renvoie (rang, valeur_str)
    def output(self) -> tuple[int, str]:
        yolo: tuple[int, str] = (self._extracted, self._queue.pop(0))
        self._extracted += 1
        return yolo

# traite un type de data
class TextProcessor(Dataprocessor):
    def __init__(self) -> None:
        super().__init__()


    def validate(self, data: Any) -> bool:
        if not isinstance(data, (str, list)):
            return False
        if isinstance(data, list):
            if not data:
                return False
            for item in data:
                if not isinstance(item, str):
                    return False
            return True
        return True


    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError ("Improper Text data")
        elif isinstance(data, str):
                self._queue.append(data)
        elif isinstance(data, list):
            for element in data: 
                self._queue.append(element)


    # récupère la donnée la plus ancienne (index 0 d'une liste)
    # la retire et renvoie (rang, valeur_str)
    def output(self) -> tuple[int, str]:
        yolo: tuple[int, str] = (self._extracted, self._queue.pop(0))
        self._extracted += 1
        return yolo


# traite un type de data
class LogProcessor(Dataprocessor):
    def __init__(self) -> None:
        super().__init__()


    def validate(self, data: Any) -> bool:
        if not isinstance(data, dict):
            return False




def main() -> None:
    print("=== Code Nexus - Data Processor ===")
    print()
    print("Testing Numeric Processor...")
    num_proc = NumericProcessor()

    print("Trying to validate input '42':", num_proc.validate(42))
    print("Trying to validate input 'Hello':", num_proc.validate("Hello"))

    print("Test invalid ingestion of string 'foo' without prior validation:")
    try:
        proc.ingest("foo")
    except ....:
        print("{e}")
    
    print("Testing Text processor")


if __name__ == "__main__":
    main()