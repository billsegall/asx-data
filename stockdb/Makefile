# Copyright (c) 2018-2024, Bill Segall
# All rights reserved. See LICENSE for details.

DB=stockdb.db
SHORTS_CSV=$(sort $(wildcard shorts/20[0-9][0-9].csv))

# What have data for, final year is partial (see below)
YEARS=01 02 03 04 05 06 07 08 09 10 11 12 13 14 15 16 17 18 19 21 22 23 24 25
MONTHS=01 02 03 04 05 06 07 08 09 10 11 12
PART_YEAR=2026
PART_MONTHS=01

all: $(DB)

# fetch_eod is manual — eoddata.com requires a paid subscription for API access
# Upgrade account then uncomment to enable:
#   fetch_eod:
#	EODDATA_USER=your@email.com EODDATA_PASS=yourpass python3 fetch_eod_soap.py

fetch_all: fetch_symbols fetch_shorts

# update: incremental refresh of symbols + shorts without touching endofday/endofmonth
update: fetch_symbols fetch_shorts

fetch_symbols:
	python3 fetch_symbols.py
	python3 stockdb.py --db $(DB) --symbols

fetch_shorts:
	python3 fetch_shorts.py
	python3 stockdb.py --db $(DB) --shorts

fetch_eod_daily:
	python3 fetch_eod_daily.py --db $(DB)

asx-eod-data/eod.csv asx-eod-data/eom.csv:
	(mkdir asx-eod-data/tmp; \
	cd asx-eod-data/tmp; \
	for zip in ../zips/*.zip; do unzip -o $$zip; done; \
	grep -vh ticker * > ../eod.csv; \
	(for year in $(YEARS); do for month in $(MONTHS); do \
		ls -1 ASX_20$$year$$month??.txt | tail -1; \
	done; done; for month in $(PART_MONTHS); do \
		ls -1 ASX_$(PART_YEAR)$$month??.txt | tail -1; \
	done) | while read eom; do grep -v ticker $$eom >> ../eom.csv; done; \
	cd ../..; \
	rm -rf asx-eod-data/tmp)
	dos2unix asx-eod-data/eod.csv
	dos2unix asx-eod-data/eom.csv


$(DB): $(SHORTS_CSV) stockdb.py asx-eod-data/eod.csv asx-eod-data/eom.csv symbols/asx-official.csv
	stockdb.py --db /tmp/.$(DB)
	sqlite3 /tmp/.$(DB) "UPDATE symbols SET current = 0 WHERE industry = 'Delisted' AND current = 1"
	mv /tmp/.$(DB) $@

clean:
	@rm -f asx-eod-data/eod.csv asx-eod-data/eom.csv stockdb.db
	@rm -rf asx-eod-data/tmp
