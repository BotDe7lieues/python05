#!/usr/bin/env python3

from typing import Any
from abc import ABC, abstractmethod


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
    print("=== Code Nexus - Data Processor ===")
    print()
    print("Testing Numeric Processor...")
    num_proc = NumericProcessor()

    print(" Trying to validate input '42':", num_proc.validate(42))
    print(" Trying to validate input 'Hello':", num_proc.validate("Hello"))

    print(" Test invalid ingestion of string 'foo' without prior validation:")
    num_proc = NumericProcessor()
    try:
        num_proc.ingest("foo")
    except ValueError as e:
        print(f" {e}")
    print(" Processing data: [1, 2, 3, 4, 5]")
    num_list: list[int] = [1, 2, 3, 4, 5]
    print(" Extracting 3 values...")
    num_proc.ingest(num_list)
    for _ in range(3):
        print(f" Numeric value {_}: {num_proc._queue[0]}")
        num_proc.output()
    # print(num_proc._queue)
    print()
    print("Testing Text processor")
    text_proc = TextProcessor()
    print(" Trying to validate input '42':", text_proc.validate('42'))
    print(" Processing data ['Hello', 'Nexus', 'World']:",
          text_proc.validate(['Hello', 'Nexus', 'World']))
    print(" Extracting 1 value...")
    text_proc.ingest(['Hello', 'Nexus', 'World'])
    print(" Text value 0:", text_proc._queue[0])
    print()
    log_proc = LogProcessor()
    print("Testing Log Processor...")
    print(" Trying to validate input: 'Hello':", log_proc.validate('hello'))
    dict_log = [{'log_level': 'NOTICE', 'log_message': 'Connection to server'},
                {'log_level': 'ERROR', 'log_message': 'Unauthorized access!!'}]
    for _ in range(2):
        log_proc.ingest(dict_log)
        output = log_proc.output()
        print(f" Log entry {output[0]}: {output[1]}")


if __name__ == "__main__":
    main()
