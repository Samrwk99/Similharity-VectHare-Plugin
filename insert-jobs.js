/**
 * VH-149: insert jobs.
 *
 * An insert used to embed its whole batch before saving anything and could not
 * be stopped: closing the page or pressing Stop left the server working on a
 * batch nobody waited for, and a crash lost every embedding of it.
 *
 * A job embeds text by text, saves what is ready every few seconds, and can be
 * watched and cancelled. Cancelling (Stop, Pause, a closed page) finishes the
 * text in progress, saves what is embedded and ends. Jobs on one collection run
 * one after another. Nothing here talks to a backend: the caller passes in how
 * to embed, save and record.
 */
const KEEP_FINISHED_MS = 10 * 60 * 1000;  // so a client that lost the answer can still ask for it
const MAX_WAIT_FOR_CANCELLED_MS = 60 * 1000; // a cancelled job stuck in a hung provider
const sleep = ms => new Promise(resolve => setTimeout(resolve, ms));

/** Error of a job that ended early; says what was saved before it ended. */
export class InsertJobError extends Error {
    constructor(cause, job) {
        super(cause?.message || String(cause));
        this.name = 'InsertJobError';
        this.cause = cause;
        if (cause?.status) this.status = cause.status;
        this.stored = [...job.stored];
        this.failedHash = job.failedHash;
        this.result = job.result;
        this.saves = [...job.saves];
    }
}

export class InsertJobs {
    constructor({ saveEveryMs = 2500, keepFinishedMs = KEEP_FINISHED_MS } = {}) {
        this.saveEveryMs = saveEveryMs;
        this.keepFinishedMs = keepFinishedMs;
        this.jobs = new Map();     // `${user}\0${id}` -> job
        this.active = new Map();   // collection key -> jobs waiting or running, in order
    }

    #jobKey(user, id) { return `${user}\u0000${id}`; }

    #forgetOld() {
        const now = Date.now();
        for (const [key, job] of this.jobs) {
            if (job.finishedAt && now - job.finishedAt > this.keepFinishedMs) this.jobs.delete(key);
        }
    }

    /**
     * Runs one insert to its end.
     * @param {object} o
     * @param {string|null} o.id Client's id for this insert (status/cancel need it)
     * @param {string} o.user SillyTavern user handle
     * @param {string} o.collectionKey Jobs with the same key never overlap
     * @param {object[]} o.items Items ({hash, text, vector?, ...})
     * @param {number} [o.embedStep] Texts per embedding call (1 unless the provider takes batches)
     * @param {(texts: string[], beat: Function) => Promise<number[][]>} o.embed
     * @param {(items: object[]) => Promise<any>} o.save Saves items that all have a vector
     * @param {() => Promise<void>} [o.afterFirstSave] Runs once, right after the first save
     * @param {(hashes: any[]) => Promise<Iterable>} [o.alreadyStored] Hashes that need no work (a retry)
     * @param {(lastSaveMs: number) => number} [o.saveInterval] Time between saves
     * @returns {Promise<object>} the finished job (state 'done' or 'cancelled')
     */
    async run(o) {
        this.#forgetOld();
        const job = {
            id: o.id || null, user: o.user, collectionKey: o.collectionKey,
            state: 'waiting', total: o.items.length, embedded: 0, stored: [],
            saves: [], // how many chunks each save wrote, in order
            cancelRequested: null, failedHash: null, error: null, result: null,
            startedAt: Date.now(), lastProgressAt: Date.now(), finishedAt: null,
        };
        if (job.id) {
            if (this.jobs.has(this.#jobKey(job.user, job.id))) {
                throw Object.assign(new Error('This insert is already known'), { status: 409 });
            }
            this.jobs.set(this.#jobKey(job.user, job.id), job);
        }
        const line = this.active.get(job.collectionKey) || [];
        this.active.set(job.collectionKey, line);
        line.push(job);
        o.onStart?.(job);
        try {
            await this.#waitForTurn(job, line);
            if (!job.cancelRequested) {
                job.state = 'running';
                job.lastProgressAt = Date.now();
                await this.#work(job, o);
            }
            job.state = job.cancelRequested && job.stored.length < job.total ? 'cancelled' : 'done';
            return job;
        } catch (error) {
            job.state = 'failed';
            job.error = error?.message || String(error);
            throw new InsertJobError(error, job);
        } finally {
            job.finishedAt = Date.now();
            line.splice(line.indexOf(job), 1);
            if (!line.length) this.active.delete(job.collectionKey);
        }
    }

    async #waitForTurn(job, line) {
        while (line[0] !== job && !job.cancelRequested) {
            const ahead = line[0];
            // A cancelled job whose provider never answers must not block the next one for good.
            if (ahead.cancelRequested && line[1] === job &&
                Date.now() - ahead.cancelRequested.at > MAX_WAIT_FOR_CANCELLED_MS) return;
            job.lastProgressAt = Math.max(job.lastProgressAt, ahead.lastProgressAt);
            await sleep(50);
        }
    }

    async #work(job, o) {
        const beat = () => { job.lastProgressAt = Date.now(); };
        let items = o.items;
        if (o.alreadyStored) {
            const have = new Set([...await o.alreadyStored(items.map(item => item.hash))].map(String));
            job.stored.push(...items.filter(item => have.has(String(item.hash))).map(item => item.hash));
            items = items.filter(item => !have.has(String(item.hash)));
            job.embedded = job.stored.length;
            beat();
        }
        let ready = [];
        let dimension = 0;
        let saved = false;
        let lastSaveAt = Date.now();
        let lastSaveMs = 0;
        const save = async () => {
            if (!ready.length) return;
            const batch = ready;
            ready = [];
            const from = Date.now();
            job.result = await o.save(batch) ?? job.result;
            lastSaveAt = Date.now();
            lastSaveMs = lastSaveAt - from;
            // Counted first: they are stored even if what follows fails.
            for (const item of batch) job.stored.push(item.hash);
            job.saves.push(batch.length);
            beat();
            // The collection's settings are recorded right after its first chunks
            // exist, here on the server, so no closed page can come between them.
            if (!saved) {
                saved = true;
                if (o.afterFirstSave) await o.afterFirstSave(job.result);
            }
        };
        const step = Math.max(1, o.embedStep || 1);
        let failure = null;
        for (let i = 0; i < items.length && !job.cancelRequested;) {
            const part = items[i].vector ? [items[i]] : [];
            if (!part.length) {
                while (part.length < step && i + part.length < items.length && !items[i + part.length].vector) {
                    part.push(items[i + part.length]);
                }
            }
            i += part.length;
            try {
                const vectors = part[0].vector ? [part[0].vector]
                    : await o.embed(part.map(item => item.text), beat);
                part.forEach((item, n) => {
                    const vector = vectors?.[n];
                    if (!Array.isArray(vector) || !vector.length) throw new Error('The embedding provider returned no vector');
                    dimension ||= vector.length;
                    if (vector.length !== dimension) {
                        throw new Error(`Vector dimension mismatch inside one insert: ${dimension} and ${vector.length}`);
                    }
                });
                part.forEach((item, n) => ready.push({ ...item, vector: vectors[n] }));
            } catch (error) {
                if (part.length === 1) job.failedHash = part[0].hash;
                failure = error;
                break;
            }
            job.embedded += part.length;
            beat();
            const interval = o.saveInterval ? o.saveInterval(lastSaveMs) : this.saveEveryMs;
            if (Date.now() - lastSaveAt >= interval) await save();
        }
        // Whatever ended the loop, embedded work is saved.
        await save();
        if (failure) throw failure;
    }

    /** What a client may know about its own job, or null when unknown. */
    status(user, id, withHashes = false) {
        const job = this.jobs.get(this.#jobKey(user, id));
        if (!job) return null;
        return {
            state: job.state, total: job.total, embedded: job.embedded, stored: job.stored.length,
            saves: [...job.saves], storage: job.result ?? null,
            idleMs: job.finishedAt ? 0 : Date.now() - job.lastProgressAt,
            ...(withHashes ? { storedHashes: [...job.stored] } : {}),
            ...(job.finishedAt ? { finished: true, storedHashes: [...job.stored], failedHash: job.failedHash,
                error: job.error } : {}),
        };
    }

    /** Asks a job to finish the text in progress, save and end. */
    cancel(job, reason) {
        if (!job || job.finishedAt || job.cancelRequested) return false;
        job.cancelRequested = { at: Date.now(), reason };
        return true;
    }

    cancelById(user, id, reason) {
        return this.cancel(this.jobs.get(this.#jobKey(user, id)), reason);
    }

    /**
     * Waits until no abandoned job works on a collection any more.
     * takeOver: the caller holds the collection's lease, so whatever still runs
     * belongs to a page that is gone (a phone that lost its network leaves its
     * connection open for minutes): those jobs are ended too.
     * @returns {Promise<{running: number, abandoned: number}>} what is still at work
     */
    async settle(collectionKey, { takeOver = false, maxWaitMs = 20000 } = {}) {
        if (takeOver) for (const job of this.active.get(collectionKey) || []) this.cancel(job, 'another page took over');
        const until = Date.now() + maxWaitMs;
        const abandoned = () => (this.active.get(collectionKey) || []).filter(job => job.cancelRequested).length;
        while (abandoned() && Date.now() < until) await sleep(50);
        const line = this.active.get(collectionKey) || [];
        return { running: line.length - abandoned(), abandoned: abandoned() };
    }
}
