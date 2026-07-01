# 🚀 Real-Time Embedded Systems: Bluesky Firehose Telemetry

Αυτό το αποθετήριο περιέχει την τελική εργασία για το μάθημα των Ενσωματωμένων Συστημάτων Πραγματικού Χρόνου (2026). Το σύστημα υλοποιήθηκε σε **γλώσσα C (User Space)** και εκτελείται σε **Raspberry Pi**, επιτυγχάνοντας πραγματικού χρόνου ανάλυση και καταγραφή δεδομένων τηλεμετρίας.

## 📌 Περιγραφή Συστήματος
Το πρόγραμμα συνδέεται ασύγχρονα στο παγκόσμιο δίκτυο **Bluesky Jetstream (Firehose)** μέσω WebSockets. Χρησιμοποιώντας το μοντέλο **Παραγωγού-Καταναλωτή (Producer-Consumer)**, λαμβάνει χιλιάδες JSON μηνύματα, τα αναλύει (cJSON) και εξάγει στατιστικά (commits, identities, accounts, info) σε πραγματικό χρόνο, παρακολουθώντας παράλληλα τον φόρτο της CPU και την πληρότητα της μνήμης (Circular Buffer).

## ⚙️ Αρχιτεκτονική (POSIX Threads)
Το σύστημα βασίζεται σε 3 ανεξάρτητα νήματα (pthreads), πλήρως συγχρονισμένα με Mutexes και Condition Variables:
1. **Producer Thread:** Δικτυακή επικοινωνία (libwebsockets) και ασύγχρονη εγγραφή δεδομένων σε κυκλικό buffer 2048 θέσεων.
2. **Consumer Thread:** Event-driven ανάλυση JSON δεδομένων και ενημέρωση των global counters με μηδενικό memory leakage.
3. **Monitor Thread:** Αυστηρά συγχρονισμένο περιοδικό νήμα (ακριβώς 1.0s μέσω `clock_nanosleep` με `TIMER_ABSTIME` για αποφυγή clock drift), το οποίο συλλέγει τα metrics και εγγράφει στο CSV αρχείο καταγραφής.

## 📂 Περιεχόμενα Αποθετηρίου
* `main.c`: Ο πλήρης πηγαίος κώδικας της εφαρμογής.
* `Makefile`: Το αρχείο μεταγλώττισης του κώδικα με τα απαραίτητα flags (`-pthread`, `-lwebsockets`, `-lcjson`, `-lrt`).
* `metrics_log.txt`: Το αρχείο των δεδομένων από την 24ωρη, αδιάλειπτη εκτέλεση στο Raspberry Pi.
* `jetstream.service`: Το Systemd service file που χρησιμοποιήθηκε για την daemonized εκτέλεση του προγράμματος με `Restart=always`.
* `Αναφορά.pdf`: Η τελική αναφορά με την αρχιτεκτονική του κώδικα και τα διαγράμματα ανάλυσης απόδοσης (Jitter, CPU %, Buffer %) σε MATLAB.

## 🛠️ Οδηγίες Εκτέλεσης (Compile & Run)
Για τη μεταγλώττιση του κώδικα σε περιβάλλον Linux, απαιτούνται οι βιβλιοθήκες `libwebsockets` και `cJSON`. Αφού πλοηγηθείτε στον φάκελο, εκτελέστε:

```bash
make
./jetstream_rt
