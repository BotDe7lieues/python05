#!/usr/bin/env python3

from typing import Any
from abc import ABC, abstractmethod


class Datastream():
    def __init__(self) -> None:
        # liste de processeurs
        self.list_proc: list[Dataprocessor] = []

    def register_processor(self, proc: DataProcessor) -> None:
        self.list_proc.append(proc)

    def process_stream(self, stream: list[Any]) -> None:
        self.stream = stream
        for x in stream:
            for proc in self.list_proc:
                proc.ingest(x)
                if proc.validate(x):
                    break
            else:
                print("DataStream error - Can't process element in stream:", x)

    def print_processors_stats(self) -> None:
        if not self.list_proc:
            print("No processor found, no data")
            return
        for proc in self.list_proc:
            total = proc._extracted + len(proc._queue)
            print(f"{proc._name}: total {total} items processed,"
                  f" remaining {len(proc._queue)} on processor")


# définit l'interface commune de traitement
# définit les méthodes que les sous classes vont implémenter
class Dataprocessor(ABC):
    def __init__(self) -> None:
        self._queue: list[str] = []
        self._extracted: int = 0

    @abstractmethod
    def validate(self, data: Any) -> bool:
        pass

    @abstractmethod
    def ingest(self, data: Any) -> None:
        pass

    # récupère la donnée la plus ancienne (index 0 d'une liste)
    # la retire et renvoie (rang, valeur_str)
    def output(self) -> tuple[int, str]:
        extracted: tuple[int, str] = (self._extracted, self._queue.pop(0))
        self._extracted += 1
        return extracted


# décrit la structure
class NumericProcessor(Dataprocessor):
    def __init__(self) -> None:
        super().__init__()
        self._name = "Numeric Processor"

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
                if (
                    isinstance(item, bool)
                    or not isinstance(item, (float, int))
                ):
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


# traite les (listes de)str
class TextProcessor(Dataprocessor):
    def __init__(self) -> None:
        super().__init__()
        self._name = "Text Processor"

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
            raise ValueError("Improper Text data")
        elif isinstance(data, str):
            self._queue.append(data)
        elif isinstance(data, list):
            for element in data:
                self._queue.append(element)


# traite les (listes de)dictionnaires
class LogProcessor(Dataprocessor):
    def __init__(self) -> None:
        super().__init__()
        self._name = "Log Processor"

    def validate(self, data: Any) -> bool:
        if isinstance(data, list):
            if not data:
                return False
            candidates = data
        elif isinstance(data, dict):
            candidates = [data]
        else:
            return False
        for item in candidates:
            if not isinstance(item, dict):
                return False
        for k, v in item.items():
            if not isinstance(k, str) or not isinstance(v, str):
                return False
        return True

    def ingest(self, data: Any) -> None:
        if not self.validate(data):
            raise ValueError("Improper Text data")
        elif isinstance(data, list):
            for dictionnary in data:
                # va mettre un deux point et un espace entre chaque val
                value = ": ".join(dictionnary.values())
                self._queue.append(value)
        else:
            value = ": ".join(data.values())
            self._queue.append(value)


def main() -> None:
    print("Initialize Data Stream...")
    print("== DataStream statistics ==")
    stream: Datastream = Datastream()
    stream.print_processors_stats()


if __name__ == "__main__":
    main()
