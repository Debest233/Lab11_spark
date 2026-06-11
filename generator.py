import os
import time
import random
from datetime import datetime, timedelta

# Folder, do którego będą trafiać nowe pliki
output_dir = "data/input_stream"

categories = ["books", "electronics", "clothing", "home"]
statuses = ["paid", "pending", "failed"]

print("Uruchamiam generator danych strumieniowych. Naciśnij Ctrl+C, aby zatrzymać.")
file_index = 1

try:
    while True:
        # Generujemy nazwę pliku
        filename = os.path.join(output_dir, f"batch_{file_index:04d}.csv")

        with open(filename, "w") as f:
            f.write("event_time,user_id,category,amount,status\n")

            # W każdym pliku znajdzie się od 3 do 8 losowych transakcji
            for _ in range(random.randint(3, 8)):
                # Symulacja: 80% to dane aktualne, 20% to dane opóźnione o 15 minut (potrzebne do Zadania 4)
                if random.random() > 0.8:
                    event_time = datetime.now() - timedelta(minutes=15)
                else:
                    event_time = datetime.now()

                user_id = f"u{random.randint(1, 100):03d}"
                category = random.choice(categories)
                amount = round(random.uniform(10.0, 500.0), 2)
                status = random.choice(statuses)

                f.write(f"{event_time.strftime('%Y-%m-%d %H:%M:%S')},{user_id},{category},{amount},{status}\n")

        print(f"Wygenerowano plik: {filename}")
        file_index += 1
        time.sleep(5)

except KeyboardInterrupt:
    print("\nZatrzymano generator.")