/**
 * AudioWorklet fuer die Sendetaste.
 * Rechnet den Mikrofonton schon im Geraet auf 8 kHz um (mehr uebertraegt FRN
 * nicht) und schickt ihn in 40-ms-Paketen: rund 1/6 der Datenmenge und 25 statt
 * 375 Pakete je Sekunde -- unterwegs im Mobilfunk entscheidend (25.12.).
 */
const ZIEL_RATE = 8000;
const PAKET     = 320;      // 40 ms
const HALB_S    = 0.002;    // halbe Filterlaenge in Sekunden
const GRENZE_HZ = 3600;     // Tiefpass gegen Spiegelfrequenzen
const PHASEN    = 32;       // Zwischenstufen fuer krumme Raten (44,1 kHz)

class TxProcessor extends AudioWorkletProcessor {
    constructor() {
        super();
        this.schritt = sampleRate / ZIEL_RATE;
        this.halb    = Math.ceil(HALB_S * sampleRate);
        this.taps    = 2 * this.halb;
        // Filtertabelle: gefensterter Sinc, je Phase eine Zeile (Summe 1)
        this.tab = [];
        const fc = Math.min(GRENZE_HZ, sampleRate * 0.45) / sampleRate;
        for (let p = 0; p <= PHASEN; p++) {
            const z = new Float32Array(this.taps);
            let summe = 0;
            for (let k = 0; k < this.taps; k++) {
                const t = k - this.halb + 1 - p / PHASEN;
                const s = t === 0 ? 2 * fc : Math.sin(2 * Math.PI * fc * t) / (Math.PI * t);
                const w = 0.54 + 0.46 * Math.cos(Math.PI * Math.max(-1, Math.min(1, t / this.halb)));
                z[k] = s * w; summe += z[k];
            }
            for (let k = 0; k < this.taps; k++) z[k] /= summe;
            this.tab.push(z);
        }
        this.ein  = new Float32Array(this.taps + 4096);
        this.n    = this.halb - 1;      // Vorlauf aus Stille
        this.pos  = this.halb - 1;      // Lage des naechsten Ausgabewerts
        this.aus  = new Int16Array(PAKET);
        this.m    = 0;
    }

    process(inputs) {
        const ch = inputs[0]?.[0];
        if (!ch || ch.length === 0) return true;
        this.ein.set(ch, this.n);
        this.n += ch.length;

        while (Math.floor(this.pos) + this.halb < this.n) {
            const i = Math.floor(this.pos);
            const z = this.tab[Math.round((this.pos - i) * PHASEN)];
            const a = i - this.halb + 1;
            let y = 0;
            for (let k = 0; k < this.taps; k++) y += this.ein[a + k] * z[k];
            y = Math.max(-1, Math.min(1, y));
            this.aus[this.m++] = y < 0 ? y * 0x8000 : y * 0x7FFF;
            if (this.m === PAKET) {
                this.port.postMessage(this.aus.buffer, [this.aus.buffer]);
                this.aus = new Int16Array(PAKET);
                this.m = 0;
            }
            this.pos += this.schritt;
        }
        // Verbrauchtes vorn abschneiden
        const weg = Math.floor(this.pos) - this.halb + 1;
        if (weg > 0) {
            this.ein.copyWithin(0, weg, this.n);
            this.n -= weg; this.pos -= weg;
        }
        return true;
    }
}
registerProcessor("tx-processor", TxProcessor);
