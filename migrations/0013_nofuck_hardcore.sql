-- /nofuck_hardcore: an edit made during a streak counts even for a message sent before it.
ALTER TABLE chats ADD COLUMN nofuck_hardcore BOOLEAN NOT NULL DEFAULT FALSE;
