import argparse
import hashlib
import os
import re
import shutil
import tempfile
import zipfile

import PyPDF2
import psycopg
from dotenv import load_dotenv
from sshtunnel import SSHTunnelForwarder


DEUTSCHE_MONATE = [
    "Januar",
    "Februar",
    "März",
    "April",
    "Mai",
    "Juni",
    "Juli",
    "August",
    "September",
    "Oktober",
    "November",
    "Dezember",
]

MONAT_VARIANTEN = {
    "jan": "Januar",
    "feb": "Februar",
    "mär": "März",
    "apr": "April",
    "mai": "Mai",
    "jun": "Juni",
    "jul": "Juli",
    "aug": "August",
    "sep": "September",
    "okt": "Oktober",
    "nov": "November",
    "dez": "Dezember",
}


def _as_bool(value, default=False):
    if value is None:
        return default
    return str(value).strip().lower() in {"1", "true", "yes", "ja", "on"}


def _as_int(value, default):
    if value in (None, ""):
        return default
    return int(value)


def _normalize_path(value):
    if not value:
        return value
    expanded = os.path.expandvars(os.path.expanduser(value))
    return os.path.normpath(os.path.abspath(expanded))


def lade_konfiguration():
    load_dotenv()

    file_pattern = os.getenv("FILE_PATTERN", r".*?-(\d{6})-.*\.pdf")
    config = {
        "ordner_pfad": _normalize_path(os.getenv("SCAN_ROOT_PATH")),
        "archiv_pfad": _normalize_path(os.getenv("ARCHIVE_PATH")),
        "muster": re.compile(file_pattern),
        "db": {
            "dbname": os.getenv("DB_NAME"),
            "user": os.getenv("DB_USER"),
            "password": os.getenv("DB_PASSWORD"),
            "host": os.getenv("DB_HOST", "127.0.0.1"),
            "port": _as_int(os.getenv("DB_PORT"), 5432),
        },
        "ssh": {
            "use_tunnel": _as_bool(os.getenv("USE_SSH_TUNNEL"), False),
            "host": os.getenv("SSH_HOST"),
            "port": _as_int(os.getenv("SSH_PORT"), 22),
            "user": os.getenv("SSH_USER"),
            "password": os.getenv("SSH_PASSWORD"),
            "pkey": _normalize_path(os.getenv("SSH_PKEY")),
            "pkey_password": os.getenv("SSH_PKEY_PASSWORD"),
            "remote_bind_host": os.getenv("SSH_REMOTE_BIND_HOST", os.getenv("DB_HOST", "127.0.0.1")),
            "remote_bind_port": _as_int(os.getenv("SSH_REMOTE_BIND_PORT"), _as_int(os.getenv("DB_PORT"), 5432)),
            "local_bind_host": os.getenv("SSH_LOCAL_BIND_HOST", "127.0.0.1"),
            "local_bind_port": _as_int(os.getenv("SSH_LOCAL_BIND_PORT"), 0),
        },
    }

    pflichtfelder = {
        "SCAN_ROOT_PATH": config["ordner_pfad"],
        "ARCHIVE_PATH": config["archiv_pfad"],
        "DB_NAME": config["db"]["dbname"],
        "DB_USER": config["db"]["user"],
        "DB_PASSWORD": config["db"]["password"],
    }

    fehlend = [name for name, wert in pflichtfelder.items() if not wert]
    if fehlend:
        raise ValueError("Fehlende .env-Konfiguration: " + ", ".join(fehlend))

    if config["ssh"]["use_tunnel"]:
        ssh_fehler = []
        for feld in ["host", "user"]:
            if not config["ssh"][feld]:
                ssh_fehler.append(f"SSH_{feld.upper()}")
        if not config["ssh"]["password"] and not config["ssh"]["pkey"]:
            ssh_fehler.append("SSH_PASSWORD oder SSH_PKEY")
        if ssh_fehler:
            raise ValueError(
                "USE_SSH_TUNNEL=true, aber folgende Angaben fehlen: " + ", ".join(ssh_fehler)
            )

    return config


def extrahiere_monat_jahr_aus_pdf(dateipfad):
    try:
        with open(dateipfad, "rb") as datei:
            pdf_reader = PyPDF2.PdfReader(datei)
            if not pdf_reader.pages:
                return None, None
            text = pdf_reader.pages[0].extract_text() or ""
            for zeile in text.split("\n"):
                jahr_match = re.search(r"\b(202[0-9]|203[0-9])\b", zeile)
                if jahr_match:
                    jahr = int(jahr_match.group(1))
                    for monat in DEUTSCHE_MONATE:
                        if monat.lower() in zeile.lower():
                            return monat, jahr
                    for abk, vollname in MONAT_VARIANTEN.items():
                        if abk in zeile.lower():
                            return vollname, jahr
    except Exception as e:
        print(f"Fehler beim Lesen der PDF {dateipfad}: {e}")
    return None, None


def pruefe_entgeltabrechnung_im_inhalt(dateipfad):
    try:
        with open(dateipfad, "rb") as datei:
            pdf_reader = PyPDF2.PdfReader(datei)
            if not pdf_reader.pages:
                return False
            text = pdf_reader.pages[0].extract_text() or ""
            for zeile in text.split("\n")[:10]:
                if "entgeltabrechnung" in zeile.lower():
                    return True
    except Exception as e:
        print(f"Fehler beim Prüfen der PDF {dateipfad}: {e}")
    return False


def get_mitarbeiter_id(cursor, personalnummer):
    try:
        cursor.execute("SELECT id FROM mitarbeiter WHERE name_im_dateinamen = %s", (personalnummer,))
        result = cursor.fetchone()
        if result:
            return result[0]
        print(
            f"Warnung: Mitarbeiter mit Personalnummer '{personalnummer}' nicht in der DB gefunden. Überspringe Datei."
        )
        return None
    except Exception as e:
        print(f"DB-Fehler bei der Suche nach Personalnummer '{personalnummer}': {e}")
        return None


def archiviere_datei(quellpfad, monat, jahr, archiv_pfad):
    try:
        if not monat or not jahr:
            monat, jahr = "Unsortiert", ""
        unterordner = os.path.join(archiv_pfad, str(jahr), monat)
        os.makedirs(unterordner, exist_ok=True)
        dateiname = os.path.basename(quellpfad)
        zielpfad = os.path.join(unterordner, dateiname)
        shutil.move(quellpfad, zielpfad)
        print(f"Datei erfolgreich nach '{zielpfad}' archiviert.")
        return zielpfad
    except Exception as e:
        print(f"FEHLER beim Archivieren der Datei {quellpfad}: {e}")
        return None


def _erstelle_ssh_tunnel(ssh_config):
    tunnel_kwargs = {
        "ssh_address_or_host": (ssh_config["host"], ssh_config["port"]),
        "ssh_username": ssh_config["user"],
        "remote_bind_address": (ssh_config["remote_bind_host"], ssh_config["remote_bind_port"]),
        "local_bind_address": (ssh_config["local_bind_host"], ssh_config["local_bind_port"]),
    }

    if ssh_config["pkey"]:
        tunnel_kwargs["ssh_pkey"] = ssh_config["pkey"]
        if ssh_config["pkey_password"]:
            tunnel_kwargs["ssh_private_key_password"] = ssh_config["pkey_password"]
    else:
        tunnel_kwargs["ssh_password"] = ssh_config["password"]

    tunnel = SSHTunnelForwarder(**tunnel_kwargs)
    tunnel.start()
    return tunnel


def _verbinde_db(config):
    tunnel = None
    db_config = dict(config["db"])

    if config["ssh"]["use_tunnel"]:
        print("Baue SSH-Tunnel zur Datenbank auf...")
        tunnel = _erstelle_ssh_tunnel(config["ssh"])
        db_config["host"] = config["ssh"]["local_bind_host"]
        db_config["port"] = tunnel.local_bind_port
        print(
            f"SSH-Tunnel aktiv: {db_config['host']}:{db_config['port']} -> "
            f"{config['ssh']['remote_bind_host']}:{config['ssh']['remote_bind_port']}"
        )

    print("Verbinde mit PostgreSQL-Datenbank...")
    conn = psycopg.connect(**db_config)
    print("Verbindung erfolgreich.")
    return conn, tunnel


def _normalisiere_vergleichspfad(pfad):
    normalisiert = os.path.normpath(pfad)
    return normalisiert.replace("\\", "/").lower()


def _verknuepfe_archivdatei_mit_bestehendem_datensatz(cursor, mitarbeiter_id, monat, jahr, voller_pfad):
    cursor.execute(
        """
        SELECT id, archivpfad
        FROM abrechnungen
        WHERE mitarbeiter_id = %s
          AND monat IS NOT DISTINCT FROM %s
          AND jahr IS NOT DISTINCT FROM %s
        ORDER BY id
        LIMIT 1
        """,
        (mitarbeiter_id, monat, jahr),
    )
    datensatz = cursor.fetchone()
    if not datensatz:
        return False

    abrechnung_id, bestehender_archivpfad = datensatz
    if bestehender_archivpfad and _normalisiere_vergleichspfad(bestehender_archivpfad) == _normalisiere_vergleichspfad(voller_pfad):
        print(f"Info: Abrechnung bereits vorhanden (ID: {abrechnung_id}), Archivpfad ist bereits korrekt gesetzt.")
        return True

    cursor.execute(
        "UPDATE abrechnungen SET archivpfad = %s WHERE id = %s",
        (voller_pfad, abrechnung_id),
    )
    cursor.connection.commit()
    print(f"Info: Bestehender Datensatz aktualisiert (ID: {abrechnung_id}), Archivpfad nachgezogen.")
    return True


def pruefe_archiv_gegen_datenbank(cursor, archiv_pfad, muster=None, importiere_fehlende=False):
    print("\nStarte optionalen Archiv-DB-Abgleich...")
    print(f"Verwendeter Archivpfad aus .env: {archiv_pfad}")

    if not os.path.isdir(archiv_pfad):
        print(f"FEHLER: ARCHIVE_PATH ist kein gültiger Ordner oder nicht erreichbar: {archiv_pfad}")
        return

    archiv_dateien = []
    verarbeitete_ordner = 0
    zugriffsfehler = []

    def _on_walk_error(error):
        meldung = f"{type(error).__name__}: {error}"
        zugriffsfehler.append(meldung)
        print(f"WARNUNG: Ordner konnte nicht gelesen werden: {meldung}")

    for ordner, _, dateien in os.walk(archiv_pfad, followlinks=True, onerror=_on_walk_error):
        verarbeitete_ordner += 1
        for datei in dateien:
            if not datei.lower().endswith(".pdf"):
                continue
            voller_pfad = os.path.join(ordner, datei)
            archiv_dateien.append((os.path.normpath(voller_pfad), _normalisiere_vergleichspfad(voller_pfad)))

    print(
        f"Archiv rekursiv durchsucht: {verarbeitete_ordner} Ordner geprüft, {len(archiv_dateien)} PDF-Datei(en) gefunden."
    )
    if zugriffsfehler:
        print(f"Hinweis: {len(zugriffsfehler)} Ordner konnten nicht gelesen werden.")

    if not archiv_dateien:
        print("Keine PDF-Dateien im Archiv gefunden. Abgleich beendet.")
        return

    cursor.execute("SELECT archivpfad FROM abrechnungen WHERE archivpfad IS NOT NULL")
    db_pfade = {
        _normalisiere_vergleichspfad(archivpfad)
        for (archivpfad,) in cursor.fetchall()
        if archivpfad
    }

    fehlende_in_db = sorted(
        originalpfad for originalpfad, vergleichspfad in archiv_dateien if vergleichspfad not in db_pfade
    )

    if not fehlende_in_db:
        print(f"Archiv-DB-Abgleich erfolgreich: {len(archiv_dateien)} Archivdatei(en) geprüft, keine Lücken gefunden.")
        return

    print(
        "WARNUNG: "
        f"{len(fehlende_in_db)} von {len(archiv_dateien)} Archivdatei(en) sind nicht in der Datenbank hinterlegt."
    )
    print("Fehlende Archivdateien in der DB:")
    for pfad in fehlende_in_db:
        print(f" - {pfad}")

    if not importiere_fehlende:
        return

    if muster is None:
        print("FEHLER: Kein Dateimuster für den Import fehlender Archivdateien verfügbar.")
        return

    print("\nStarte Import der fehlenden Archivdateien in die Datenbank...")
    importierte = 0
    uebersprungen = 0

    for voller_pfad in fehlende_in_db:
        dateiname = os.path.basename(voller_pfad)
        match = muster.match(dateiname)
        if not match:
            print(f"Warnung: Dateiname passt nicht zum FILE_PATTERN, überspringe: {voller_pfad}")
            uebersprungen += 1
            continue

        personalnummer = match.group(1)
        mitarbeiter_id = get_mitarbeiter_id(cursor, personalnummer)
        if not mitarbeiter_id:
            uebersprungen += 1
            continue

        if not pruefe_entgeltabrechnung_im_inhalt(voller_pfad):
            print(f"Info: Schlüsselwort nicht im Inhalt gefunden, überspringe: {voller_pfad}")
            uebersprungen += 1
            continue

        monat, jahr = extrahiere_monat_jahr_aus_pdf(voller_pfad)

        try:
            with open(voller_pfad, "rb") as datei:
                pdf_inhalt = datei.read()
        except Exception as e:
            print(f"Fehler beim Einlesen der Archivdatei {voller_pfad}: {e}")
            uebersprungen += 1
            continue

        try:
            cursor.execute(
                """
                INSERT INTO abrechnungen (mitarbeiter_id, monat, jahr, pdf_inhalt, dateiname_original, archivpfad, status)
                VALUES (%s, %s, %s, %s, %s, %s, 'neu') RETURNING id;
                """,
                (mitarbeiter_id, monat, jahr, pdf_inhalt, dateiname, voller_pfad),
            )
            neue_id = cursor.fetchone()[0]
            cursor.connection.commit()
            importierte += 1
            print(f"Archivdatei in DB importiert (ID: {neue_id}): {voller_pfad}")
        except psycopg.IntegrityError as e:
            cursor.connection.rollback()
            constraint_name = getattr(getattr(e, "diag", None), "constraint_name", None) or "unbekannt"
            detail = getattr(getattr(e, "diag", None), "message_detail", None) or str(e)
            print(
                "Info: Archivdatei konnte nicht neu importiert werden "
                f"(Constraint: {constraint_name}). Detail: {detail}"
            )
            try:
                if _verknuepfe_archivdatei_mit_bestehendem_datensatz(
                    cursor, mitarbeiter_id, monat, jahr, voller_pfad
                ):
                    continue
            except Exception as link_error:
                print(f"FEHLER beim Verknüpfen mit bestehendem Datensatz für {voller_pfad}: {link_error}")
            uebersprungen += 1
        except Exception as e:
            print(f"FEHLER beim Importieren der Archivdatei {voller_pfad}: {e}")
            cursor.connection.rollback()
            uebersprungen += 1

    print(
        f"Import fehlender Archivdateien abgeschlossen: {importierte} importiert, {uebersprungen} übersprungen."
    )


def _entpacke_zip_dateien_aus_startordner(startordner, zielordner):
    entpackte_zip_quellen = []
    try:
        eintraege = os.listdir(startordner)
    except Exception as e:
        print(f"WARNUNG: Startordner konnte nicht gelesen werden ({startordner}): {e}")
        return entpackte_zip_quellen

    zip_dateien = [
        os.path.join(startordner, dateiname)
        for dateiname in eintraege
        if os.path.isfile(os.path.join(startordner, dateiname)) and dateiname.lower().endswith(".zip")
    ]

    if not zip_dateien:
        return entpackte_zip_quellen

    print(f"\nZIP-Prüfung: {len(zip_dateien)} ZIP-Datei(en) im Startordner gefunden.")
    for zip_pfad in zip_dateien:
        zip_basisname = os.path.splitext(os.path.basename(zip_pfad))[0]
        zip_zielordner = os.path.join(zielordner, zip_basisname)
        os.makedirs(zip_zielordner, exist_ok=True)

        try:
            with zipfile.ZipFile(zip_pfad, "r") as zip_datei:
                zip_datei.extractall(zip_zielordner)
            entpackte_zip_quellen.append((zip_pfad, zip_zielordner))
            print(f"ZIP entpackt: {zip_pfad}")
        except zipfile.BadZipFile:
            print(f"WARNUNG: Ungültige ZIP-Datei, überspringe: {zip_pfad}")
        except Exception as e:
            print(f"WARNUNG: ZIP konnte nicht entpackt werden ({zip_pfad}): {e}")

    return entpackte_zip_quellen


def _verschiebe_zip_ins_archiv(quellpfad, archiv_pfad):
    zip_archiv_ordner = os.path.join(archiv_pfad, "ZIP")
    os.makedirs(zip_archiv_ordner, exist_ok=True)

    basisname, endung = os.path.splitext(os.path.basename(quellpfad))
    zielpfad = os.path.join(zip_archiv_ordner, f"{basisname}{endung}")
    zaehler = 1
    while os.path.exists(zielpfad):
        zielpfad = os.path.join(zip_archiv_ordner, f"{basisname}_{zaehler}{endung}")
        zaehler += 1

    try:
        shutil.move(quellpfad, zielpfad)
        print(f"ZIP-Datei archiviert: {zielpfad}")
    except Exception as e:
        print(f"WARNUNG: ZIP-Datei konnte nicht archiviert werden ({quellpfad}): {e}")


def _extrahiere_text_fuer_suche(dateipfad):
    dateiendung = os.path.splitext(dateipfad)[1].lower()

    if dateiendung == ".pdf":
        try:
            with open(dateipfad, "rb") as datei:
                pdf_reader = PyPDF2.PdfReader(datei)
                texte = []
                for seite in pdf_reader.pages[:5]:
                    texte.append(seite.extract_text() or "")
                return "\n".join(texte).strip() or None
        except Exception as e:
            print(f"WARNUNG: Text konnte aus PDF nicht extrahiert werden ({dateipfad}): {e}")
            return None

    if dateiendung in {".txt", ".csv", ".xml", ".json", ".html", ".htm"}:
        try:
            with open(dateipfad, "r", encoding="utf-8", errors="ignore") as datei:
                text = datei.read()
            return text.strip() or None
        except Exception as e:
            print(f"WARNUNG: Textdatei konnte nicht gelesen werden ({dateipfad}): {e}")
            return None

    return None


def _importiere_sonstige_zip_dokumente(cursor, dateipfade, perioden, zip_quellpfad, zip_stammordner):
    if not dateipfade:
        return

    if not perioden:
        print(f"WARNUNG: Keine Periode im ZIP erkannt, sonstige Dokumente werden übersprungen: {zip_quellpfad}")
        return

    importiert = 0
    uebersprungen = 0

    for dateipfad in dateipfade:
        if not os.path.isfile(dateipfad):
            uebersprungen += 1
            continue

        dateiname = os.path.basename(dateipfad)
        relativer_pfad = os.path.relpath(dateipfad, zip_stammordner)

        try:
            with open(dateipfad, "rb") as datei:
                dokument_inhalt = datei.read()
        except Exception as e:
            print(f"WARNUNG: Datei konnte nicht gelesen werden ({dateipfad}): {e}")
            uebersprungen += 1
            continue

        dokument_hash = hashlib.sha256(dokument_inhalt).hexdigest()
        text_inhalt = _extrahiere_text_fuer_suche(dateipfad)

        for monat, jahr in sorted(perioden):
            try:
                cursor.execute(
                    """
                    INSERT INTO abrechnungsdokumente
                        (monat, jahr, dateiname_original, dateipfad_im_zip, dokument_inhalt, dokument_hash, text_inhalt, quelle_zip)
                    VALUES (%s, %s, %s, %s, %s, %s, %s, %s)
                    ON CONFLICT (monat, jahr, dokument_hash) DO NOTHING
                    RETURNING id;
                    """,
                    (
                        monat,
                        jahr,
                        dateiname,
                        relativer_pfad,
                        dokument_inhalt,
                        dokument_hash,
                        text_inhalt,
                        os.path.basename(zip_quellpfad),
                    ),
                )
                neue_zeile = cursor.fetchone()
                if neue_zeile:
                    importiert += 1
                else:
                    uebersprungen += 1
            except Exception as e:
                print(f"FEHLER beim Speichern von Zusatzdokument '{dateiname}' ({monat} {jahr}): {e}")
                cursor.connection.rollback()
                uebersprungen += 1

    print(
        f"Zusatzdokumente aus ZIP verarbeitet ({os.path.basename(zip_quellpfad)}): "
        f"{importiert} importiert, {uebersprungen} übersprungen."
    )


def _verarbeite_pdf_datei(cursor, config, voller_pfad, dateiname):
    match = config["muster"].match(dateiname)
    if not match:
        return {"verarbeitet": False, "monat": None, "jahr": None}

    personalnummer = match.group(1)

    if not pruefe_entgeltabrechnung_im_inhalt(voller_pfad):
        print(f"Info: Schlüsselwort nicht im Inhalt gefunden, überspringe: {dateiname}")
        return {"verarbeitet": False, "monat": None, "jahr": None}

    print(f"\nGefunden: {dateiname} -> Personalnummer: {personalnummer}")

    mitarbeiter_id = get_mitarbeiter_id(cursor, personalnummer)
    if not mitarbeiter_id:
        return {"verarbeitet": False, "monat": None, "jahr": None}

    monat, jahr = extrahiere_monat_jahr_aus_pdf(voller_pfad)
    try:
        with open(voller_pfad, "rb") as f:
            pdf_inhalt = f.read()
    except Exception as e:
        print(f"Fehler beim Einlesen der Datei {voller_pfad}: {e}")
        return {"verarbeitet": False, "monat": None, "jahr": None}

    try:
        cursor.execute(
            """
            INSERT INTO abrechnungen (mitarbeiter_id, monat, jahr, pdf_inhalt, dateiname_original, status)
            VALUES (%s, %s, %s, %s, %s, 'neu') RETURNING id;
            """,
            (mitarbeiter_id, monat, jahr, pdf_inhalt, dateiname),
        )
        neue_id = cursor.fetchone()[0]
        print(f"Abrechnung erfolgreich in DB gespeichert (ID: {neue_id}).")

        archivpfad = archiviere_datei(voller_pfad, monat, jahr, config["archiv_pfad"])
        if archivpfad:
            cursor.execute(
                "UPDATE abrechnungen SET archivpfad = %s WHERE id = %s",
                (archivpfad, neue_id),
            )
        return {"verarbeitet": True, "monat": monat, "jahr": jahr}

    except psycopg.IntegrityError:
        print(
            f"Info: Diese Abrechnung (ID {mitarbeiter_id}, {monat} {jahr}) existiert bereits in der DB. Archiviere trotzdem."
        )
        archiviere_datei(voller_pfad, monat, jahr, config["archiv_pfad"])
        cursor.connection.rollback()
        return {"verarbeitet": True, "monat": monat, "jahr": jahr}
    except Exception as e:
        print(f"FEHLER beim Speichern in der DB für Datei {dateiname}: {e}")
        cursor.connection.rollback()
        return {"verarbeitet": False, "monat": None, "jahr": None}


def finde_und_speichere_abrechnungen(mit_archiv_abgleich=False, importiere_fehlende_archivdateien=False):
    try:
        config = lade_konfiguration()
    except Exception as e:
        print(f"Konfigurationsfehler: {e}")
        return

    conn = None
    tunnel = None
    try:
        conn, tunnel = _verbinde_db(config)
    except Exception as e:
        print(f"KRITISCHER FEHLER: Konnte keine Verbindung zur Datenbank herstellen: {e}")
        return

    try:
        with conn:
            with conn.cursor() as cursor:
                with tempfile.TemporaryDirectory(prefix="lohn_scan_zip_") as zip_temp_basis:
                    entpackte_zip_quellen = _entpacke_zip_dateien_aus_startordner(
                        config["ordner_pfad"], zip_temp_basis
                    )
                    entpackte_ordner = [zielordner for _, zielordner in entpackte_zip_quellen]
                    entpackte_ordner_zu_zip = {
                        zielordner: zip_quellpfad for zip_quellpfad, zielordner in entpackte_zip_quellen
                    }

                    scan_wurzeln = [config["ordner_pfad"]] + entpackte_ordner

                    for scan_wurzel in scan_wurzeln:
                        ist_zip_wurzel = scan_wurzel in entpackte_ordner_zu_zip
                        perioden_im_zip = set()
                        sonstige_zip_dateien = []

                        for ordner, unterordner, dateien in os.walk(scan_wurzel):
                            if os.path.basename(ordner).lower() == "archiv":
                                unterordner[:] = []
                                continue

                            for datei in dateien:
                                voller_pfad = os.path.join(ordner, datei)
                                verarbeitung = _verarbeite_pdf_datei(cursor, config, voller_pfad, datei)
                                if ist_zip_wurzel:
                                    if verarbeitung["verarbeitet"] and verarbeitung["monat"] and verarbeitung["jahr"]:
                                        perioden_im_zip.add((verarbeitung["monat"], verarbeitung["jahr"]))
                                    else:
                                        sonstige_zip_dateien.append(voller_pfad)

                        if ist_zip_wurzel:
                            _importiere_sonstige_zip_dokumente(
                                cursor,
                                sonstige_zip_dateien,
                                perioden_im_zip,
                                entpackte_ordner_zu_zip[scan_wurzel],
                                scan_wurzel,
                            )

                    for zip_quellpfad, _ in entpackte_zip_quellen:
                        _verschiebe_zip_ins_archiv(zip_quellpfad, config["archiv_pfad"])

                if mit_archiv_abgleich or importiere_fehlende_archivdateien:
                    conn.commit()
                    pruefe_archiv_gegen_datenbank(
                        cursor,
                        config["archiv_pfad"],
                        muster=config["muster"],
                        importiere_fehlende=importiere_fehlende_archivdateien,
                    )
    finally:
        if conn:
            conn.close()
        if tunnel:
            tunnel.stop()
            print("SSH-Tunnel geschlossen.")

    print("\nScan-Vorgang abgeschlossen.")


if __name__ == "__main__":
    try:
        import PyPDF2  # noqa: F401
        import psycopg  # noqa: F401
        from dotenv import load_dotenv  # noqa: F401
        from sshtunnel import SSHTunnelForwarder  # noqa: F401
    except ImportError as e:
        modul_name = str(e).split("'")[1]
        print(f"Fehler: Das Modul '{modul_name}' ist nicht installiert.")
        print("Bitte installieren: pip install -r requirements.txt")
        raise SystemExit(1)

    parser = argparse.ArgumentParser(
        description="Scanne Lohnabrechnungen und speichere sie in der Datenbank."
    )
    parser.add_argument(
        "--mit-archiv-abgleich",
        action="store_true",
        help="Prüft zusätzlich, ob alle PDF-Dateien im Archiv in der Datenbank hinterlegt sind.",
    )
    parser.add_argument(
        "--archiv-fehlende-importieren",
        action="store_true",
        help=(
            "Importiert beim Archiv-Abgleich fehlende Archiv-PDFs in die Datenbank. "
            "Impliziert den Archiv-Abgleich."
        ),
    )
    args = parser.parse_args()

    finde_und_speichere_abrechnungen(
        mit_archiv_abgleich=args.mit_archiv_abgleich,
        importiere_fehlende_archivdateien=args.archiv_fehlende_importieren,
    )
