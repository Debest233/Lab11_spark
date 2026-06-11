# Laboratorium 11 - Przetwarzanie strumieniowe w Apache Spark

---

## Cel ćwiczenia
Praktyczne zapoznanie się z modułem Spark Structured Streaming. Skonfigurowano strumienie danych w oparciu o pliki CSV, wykonano agregacje w oknach czasowych z mechanizmem watermarking oraz przetestowano niezawodność rozwiązania za pomocą checkpointingu. 
*Projekt realizuje wymagania na ocenę 5.0 (własny ciągły generator plików testowych oraz implementacja okien przesuwających się).*

---

## Realizacja Zadań

### Zadania 1-3: Środowisko i podstawowy strumień
W celu ominięcia błędów systemu Windows (brak Hadoopa), w skryptach zaimplementowano mechanizm pobierania plików `winutils.exe` "w locie". Wczytano dane strumieniowe (`readStream`), odfiltrowano status "paid" i w trybie wyjścia `complete` wyświetlano na bieżąco sumę kwot dla poszczególnych kategorii z działającego w tle generatora danych.

![Działający strumień i agregacje](zad1_3.png)

### Zadanie 4: Okna czasowe i watermarking
Przetestowano wpływ czasu zdarzenia (rzeczywisty moment akcji) w stosunku do czasu przetwarzania (moment odczytu przez serwer). Zastosowano:
* **Okna przesuwające się (Sliding Windows):** Pozwalają na nakładanie się przedziałów (np. co 10 minut z przesunięciem co 5 minut), co daje płynniejszą analizę trendów niż sztywne okna stałe (Tumbling).
* **Watermarking:** Ustawiono na 10 minut. Zapobiega to nieskończonemu buforowaniu w pamięci RAM – system ignoruje dane, które są starsze niż 10 minut względem najnowszego odebranego rekordu.

![Wyniki analizy w oknach czasowych](zad4.png)

### Zadanie 5: Zapis, awarie i Checkpointing
Odfiltrowany strumień zapisano do formatu CSV w trybie `append` (dopisując tylko nowe zdarzenia). Aby przetestować odporność na błędy, zatrzymano działającą aplikację. 
Po jej ponownym uruchomieniu Spark, dzięki metadanym zapisanym w folderze `checkpoints`, wznowił pracę dokładnie od momentu przerwania, ignorując stare pliki. Na koniec wykonano statyczny odczyt wsadowy (Batch) w celu porównania – w przeciwieństwie do strumieniowania, metoda ta odczytuje skończony plik od początku do końca.

![Odczyt wsadowy zapisanych danych po awarii](zad5_zapis.png)