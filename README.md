# lohn-app

Dieses Projekt scannt Lohnabrechnungen als PDF, prüft Inhalt und Dateinamensmuster, schreibt die Daten in PostgreSQL und archiviert die Dateien anschließend.

## Voraussetzungen

- Python 3.10+
- PostgreSQL erreichbar (direkt oder via SSH)

Pakete installieren:

```bash
pip install -r requirements.txt
```

`psycopg[binary]` verwendet Psycopg 3 und stellt auch für aktuelle Python-Versionen wie Python 3.14 fertige Windows-Wheels bereit; eine lokale PostgreSQL-Entwicklungsumgebung mit `pg_config` ist dafür nicht erforderlich.

## Konfiguration über `.env`

Lege im Projektordner eine Datei `.env` an (Vorlage: `.env.example`).

### Allgemein

- `SCAN_ROOT_PATH` – Wurzelordner für den Scan
- `ARCHIVE_PATH` – Zielordner für Archivierung
- `FILE_PATTERN` – Regex für Dateinamen (Default: `.*?-(\d{6})-.*\.pdf`)

Pfade sind plattformübergreifend nutzbar:

- Linux/macOS z. B. `~/lohn/scanordner`
- Windows z. B. `%USERPROFILE%\\lohn\\scanordner` oder `C:/Users/<Name>/lohn/scanordner`
- `~` und Umgebungsvariablen werden automatisch aufgelöst.

### Mailer

- `SIGNATURE_HTML_PATH`
- `SMTP_SERVER`
- `SMTP_PORT` (Default: `587`)
- `SMTP_USER`
- `SMTP_PASSWORD`
- `SMTP_USE_STARTTLS` (`true`/`false`, Default: `true`)
- `EMAIL_SUBJECT_TEMPLATE` (Default: `Ihre Entgeltabrechnung{periode}`)
- `EMAIL_TEXT_FALLBACK` (Plaintext-Text mit Platzhaltern `{name}` und `{periode}`)
- `MAIL_COPY_EMAIL` (optional: erhält pro Versand eine Kopie der Abrechnungsmail)
- `DOCUMENT_COPY_RULES` (optional: Zusatzdokument-Kopien je Periode, Format `stichwort=email;stichwort2=email2`)

Beispiele für `DOCUMENT_COPY_RULES`:

- `beitragsnachweis=buchhaltung@example.com;krankenkasse=hr@example.com`
- `lohnjournal=steuerberater@example.com;sv-meldung=personal@example.com`

### PostgreSQL

- `DB_NAME`
- `DB_USER`
- `DB_PASSWORD`
- `DB_HOST` (Default: `127.0.0.1`)
- `DB_PORT` (Default: `5432`)

Vor der Nutzung der Zusatzdokument-Logik die Tabelle `abrechnungsdokumente` anlegen:

```bash
psql -d <DB_NAME> -f create_abrechnungsdokumente.sql
```

### SSH-Tunnel (optional)

- `USE_SSH_TUNNEL` – `true`/`false`
- `SSH_HOST`
- `SSH_PORT` (Default: `22`)
- `SSH_USER`
- `SSH_PASSWORD` **oder** `SSH_PKEY`
- `SSH_PKEY_PASSWORD` (optional)
- `SSH_REMOTE_BIND_HOST` (Default: `DB_HOST`)
- `SSH_REMOTE_BIND_PORT` (Default: `DB_PORT`)
- `SSH_LOCAL_BIND_HOST` (Default: `127.0.0.1`)
- `SSH_LOCAL_BIND_PORT` (Default: `0` = dynamisch)

## Workflow

### 1) Scanner ausführen

Der Scanner sucht PDFs, prüft den Inhalt, schreibt Datensätze in PostgreSQL und archiviert Dateien.
Zusätzlich werden ZIP-Dateien direkt im Startordner (`SCAN_ROOT_PATH`) automatisch entpackt und ihre Inhalte ebenfalls nach passenden Abrechnungs-PDFs durchsucht. Nach dem Scan werden diese ZIP-Dateien nach `ARCHIVE_PATH/ZIP` verschoben.

```bash
python scanner.py
```

Optionaler Archiv-DB-Abgleich (nur bei Bedarf):

```bash
python scanner.py --mit-archiv-abgleich
```

Fehlende Archivdokumente beim Abgleich direkt in die DB importieren:

```bash
python scanner.py --archiv-fehlende-importieren
```

### 2) Mailer ausführen

Der Mailer holt alle Abrechnungen, deren Status nicht `gesendet` ist (einschließlich `neu`, `fehler` und noch nicht gesetzter Statuswerte), versendet sie per SMTP und setzt den Status auf `gesendet` oder `fehler`.

```bash
python mailer.py
```

### Empfohlene Reihenfolge

1. `python scanner.py`
2. `python mailer.py`

## Hinweise

- Der Scanner überspringt Ordner mit Namen `archiv` rekursiv.
- ZIP-Dateien im Startordner (`SCAN_ROOT_PATH`) werden temporär entpackt, mitgescannt und danach nach `ARCHIVE_PATH/ZIP` verschoben.
- Gefundene PDFs werden nur verarbeitet, wenn im Inhalt der ersten Seite `Entgeltabrechnung` vorkommt.
- Sonstige Dateien aus ZIPs werden je erkannter Periode in `abrechnungsdokumente` gespeichert.
- Bei Duplicate-Fehlern (`IntegrityError`) wird die Datei trotzdem archiviert.
- Mit `--mit-archiv-abgleich` prüft der Scanner zusätzlich, ob alle PDF-Dateien im Archiv in der Tabelle `abrechnungen` über `archivpfad` vorhanden sind.
- Mit `--archiv-fehlende-importieren` werden beim Archiv-Abgleich fehlende Archiv-PDFs zusätzlich als neue Datensätze (Status `neu`) importiert.
- Der Mailer verarbeitet alle Datensätze, deren Status nicht `gesendet` ist.
- Wenn `MAIL_COPY_EMAIL` gesetzt ist, sendet der Mailer beim Versand jeder Abrechnung zusätzlich eine Kopie an diese Adresse.
- Wenn `DOCUMENT_COPY_RULES` gesetzt ist, sendet der Mailer pro Periode passende Zusatzdokumente aus `abrechnungsdokumente` an die je Stichwort konfigurierte E-Mail.