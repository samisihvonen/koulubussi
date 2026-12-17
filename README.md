# Koulubussi LIVE — Oravamäki → Taavinkylä

Yhden ruudun PWA: näyttää seuraavan suoran bussin ja arvioidun lähtö- ja saapumisajan.

## Käynnistys

```bash
docker compose up --build -d
```

Avaa http://localhost:8000 Ensimmäinen käynnistys lataa HSL:n avoimen GTFS-paketin ja käsittelee sen paikalliseen SQLite-tiedostoon (tilapäinen Render Free -levyllä). Pysäkit valitaan nimellä automaattisesti. Jos aineisto ei sisällä suoraa yhteyttä, ruutu näyttää ilmoituksen eikä keksi lähtöä.

## Reaaliaikainen tieto

Avaimeton HSL GTFS-RT Trip Updates -syöte (https://realtime.hsl.fi/realtime/trip-updates/v2/hsl) päivitetään 15 sekunnin välein. GTFS-RT-tripin tunnistus käyttää `route_id`, `start_date`, `start_time` ja `direction_id` -kenttiä HSL:n dokumentaation mukaisesti; HSL ei anna syötteessä vakaata `trip_id`-tunnusta. Jos ennustetta ei ole kyseiselle lähdölle, näytetään **Suunniteltu aikataulu**, ei LIVE-leimaa. Peruutetut ja ohitettavat pysäkit suodatetaan.

**Rajoitukset**: vain suorat yhteydet, ei vaihtoja; GTFS-paketti päivitetään kerran päivässä; RT-syötteen saatavuus riippuu HSL:stä; jos feed vanhenee yli kaksi minuuttia, ei käytetä vanhoja ennusteita. Reaaliaikaista ajoneuvon sijaintia ei näytetä.

## Render

Julkaise Docker-web-palveluna (Frankfurt / Free) GitHub-repositoriosta. Dockerfile käynnistää Flaskin sisäisen HTTP-palvelimen portissa `$PORT`. HTTPS:n hoitaa Render. GTFS-paketin lataaminen tapahtuu joka instance-käynnistyksellä, koska Free-tallennus ei ole pysyvä.

## Lähteet

- https://www.hsl.fi/en/hsl/open-data
- https://hsldevcom.github.io/gtfs_rt/

© HSL, aineisto CC BY 4.0.
