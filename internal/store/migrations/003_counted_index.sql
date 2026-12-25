-- the metrics gauge counts these at each scrape, without reading ended runs
CREATE INDEX runs_counted ON runs (queue, status)
    WHERE status IN ('queued','running','waiting','blocked','dead');
