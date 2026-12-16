CREATE TABLE IF NOT EXISTS abrechnungsdokumente (
    id BIGSERIAL PRIMARY KEY,
    monat TEXT,
    jahr INTEGER,
    dateiname_original TEXT NOT NULL,
    dateipfad_im_zip TEXT,
    dokument_inhalt BYTEA NOT NULL,
    dokument_hash TEXT NOT NULL,
    text_inhalt TEXT,
    quelle_zip TEXT,
    erstellt_am TIMESTAMP WITHOUT TIME ZONE NOT NULL DEFAULT CURRENT_TIMESTAMP
);

CREATE UNIQUE INDEX IF NOT EXISTS uq_abrechnungsdokumente_periode_hash
    ON abrechnungsdokumente (monat, jahr, dokument_hash);

CREATE INDEX IF NOT EXISTS idx_abrechnungsdokumente_periode
    ON abrechnungsdokumente (jahr, monat);
