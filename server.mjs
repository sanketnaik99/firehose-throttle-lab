// Firehose throttle lab: pushes synthetic Icehouse rows into a Firehose stream at a
// controlled byte rate and streams per-second results to the dashboard.
import http from 'node:http';
import https from 'node:https';
import { existsSync, readFileSync, writeFileSync } from 'node:fs';
import { parseEnv } from 'node:util';
import { readFile } from 'node:fs/promises';
import { randomBytes, randomUUID } from 'node:crypto';
import { fileURLToPath } from 'node:url';
import path from 'node:path';
import {
    FirehoseClient
    , PutRecordBatchCommand
    , PutRecordCommand
    , ListDeliveryStreamsCommand
    , DescribeDeliveryStreamCommand
} from '@aws-sdk/client-firehose';
import { CloudWatchClient, GetMetricDataCommand } from '@aws-sdk/client-cloudwatch';
import { fromIni, fromEnv } from '@aws-sdk/credential-providers';
import { NodeHttpHandler } from '@smithy/node-http-handler';

const DIR = path.dirname( fileURLToPath( import.meta.url ) );
const ENV_FILE = path.join( DIR, '.env' );
const RUNS_FILE = path.join( DIR, 'runs.json' );
const MAX_SAVED_RUNS = 500;

// Values in .env override the process env, and are re-read so edits apply without a restart.
const loadEnvFile = () => {
    if ( !existsSync( ENV_FILE ) ) return;
    for ( const [ k, v ] of Object.entries( parseEnv( readFileSync( ENV_FILE, 'utf8' ) ) ) ) {
        if ( v === '' ) delete process.env[ k ];
        else process.env[ k ] = v;
    }
};
loadEnvFile();

const PORT = Number( process.env.PORT ) || 4747;
const MiB = 1024 * 1024;

// Firehose PutRecordBatch hard limits
const MAX_RECORDS_PER_CALL = 500;
const MAX_CALL_BYTES = 4 * MiB;
const MAX_RECORD_BYTES = 1000 * 1024;

// Safety rails for a test tool
const MAX_TARGET_MIBPS = 50;
const MAX_TARGET_RPS = 3000;
const MAX_IN_FLIGHT = 2000;
const MAX_DURATION_SEC = 15 * 60;
const MAX_RETRY_QUEUE = 200_000;
const HISTORY_SECONDS = 600;

const hasEnvKeys = () => Boolean( process.env.AWS_ACCESS_KEY_ID && process.env.AWS_SECRET_ACCESS_KEY );

// ---------------------------------------------------------------------------
// Config
// ---------------------------------------------------------------------------

const config = {
    credentialSource: hasEnvKeys() ? 'env' : 'profile'     // env = keys from .env or the process env
    , profile: process.env.AWS_PROFILE || 'Engineer'
    , region: process.env.AWS_REGION || 'us-east-2'
    , streamName: process.env.FIREHOSE_STREAM_NAME || ''
    , allowProd: false

    , api: 'putRecord'                                       // putRecord | putRecordBatch
    , rateUnit: 'records'                                    // records | bytes: what the target counts
    , targetRps: 500
    , targetMiBps: 1.5
    , rampEnabled: false
    , rampFromRps: 100
    , rampToRps: 3000
    , rampFromMiBps: 0.5
    , rampToMiBps: 3
    , rampSeconds: 120

    , pacing: 'smooth'                                       // smooth | window
    , recordBytes: 1040                                      // ~ an Icehouse row
    , recordsPerCall: 500
    , flushMs: 200
    , maxInFlight: 512
    , chargeMinKiB: false                                    // §7: charge max( bytes, 1 KiB ) per call
    , payload: 'icehouse'                                    // icehouse | random
    , retryFailed: false
    , maxDurationSec: 120
    , quotaMiBps: 1                                          // reference line when the rate is in MiB/s
    , quotaRps: 1000                                         // reference line when the rate is in records/s (calls/s limit)
};

const NUMERIC_BOUNDS = {
    targetMiBps: [ 0.01, MAX_TARGET_MIBPS ]
    , targetRps: [ 1, MAX_TARGET_RPS ]
    , rampFromRps: [ 1, MAX_TARGET_RPS ]
    , rampToRps: [ 1, MAX_TARGET_RPS ]
    , quotaRps: [ 1, 100_000 ]
    , rampFromMiBps: [ 0.01, MAX_TARGET_MIBPS ]
    , rampToMiBps: [ 0.01, MAX_TARGET_MIBPS ]
    , rampSeconds: [ 5, MAX_DURATION_SEC ]
    , recordBytes: [ 64, MAX_RECORD_BYTES ]
    , recordsPerCall: [ 1, MAX_RECORDS_PER_CALL ]
    , flushMs: [ 10, 5000 ]
    , maxInFlight: [ 1, MAX_IN_FLIGHT ]
    , maxDurationSec: [ 5, MAX_DURATION_SEC ]
    , quotaMiBps: [ 0.1, 100 ]
};

const applyConfig = ( patch ) => {
    for ( const [ key, value ] of Object.entries( patch ) ) {
        if ( !( key in config ) ) continue;
        if ( key === 'credentialSource' ) credentialSourceChosen = true;
        if ( key in NUMERIC_BOUNDS ) {
            const n = Number( value );
            if ( !Number.isFinite( n ) ) continue;
            const [ lo, hi ] = NUMERIC_BOUNDS[ key ];
            config[ key ] = Math.min( hi, Math.max( lo, n ) );
        } else if ( typeof config[ key ] === 'boolean' ) {
            config[ key ] = Boolean( value );
        } else {
            config[ key ] = String( value ).trim();
        }
    }
    if ( ![ 'smooth', 'window' ].includes( config.pacing ) ) config.pacing = 'smooth';
    if ( ![ 'icehouse', 'random' ].includes( config.payload ) ) config.payload = 'icehouse';
    if ( ![ 'putRecord', 'putRecordBatch' ].includes( config.api ) ) config.api = 'putRecord';
    if ( ![ 'records', 'bytes' ].includes( config.rateUnit ) ) config.rateUnit = 'records';
    if ( ![ 'env', 'profile' ].includes( config.credentialSource ) ) config.credentialSource = 'profile';
    config.recordBytes = Math.round( config.recordBytes );
    config.recordsPerCall = Math.round( config.recordsPerCall );
};

const recordsPerCall = () => Math.max( 1, Math.min( config.recordsPerCall, Math.floor( MAX_CALL_BYTES / config.recordBytes ) ) );

// ---------------------------------------------------------------------------
// AWS clients (cached per credential source + region)
// ---------------------------------------------------------------------------

let clients = null;
let clientsKey = '';

const credentialDescription = () => (
    config.credentialSource === 'env'
        ? `access key ${ ( process.env.AWS_ACCESS_KEY_ID || '' ).slice( 0, 4 ) }…${ ( process.env.AWS_ACCESS_KEY_ID || '' ).slice( -4 ) } (.env)`
        : `profile ${ config.profile }`
);

// Re-read .env so keys added while the server runs are picked up without a restart.
let credentialSourceChosen = false;
let lastEnvLoadAt = 0;
const refreshEnv = ( force = false ) => {
    if ( !force && Date.now() - lastEnvLoadAt < 3000 ) return;       // getClients() runs on every call
    lastEnvLoadAt = Date.now();
    loadEnvFile();
    if ( !credentialSourceChosen ) config.credentialSource = hasEnvKeys() ? 'env' : 'profile';
};

const getClients = () => {
    refreshEnv();
    const key = `${ config.credentialSource }|${ config.profile }|${ config.region }|${ process.env.AWS_ACCESS_KEY_ID }|${ process.env.AWS_SESSION_TOKEN?.slice( -8 ) }`;
    if ( clients && clientsKey === key ) return clients;

    const credentials = config.credentialSource === 'env' ? fromEnv() : fromIni( { profile: config.profile } );
    const requestHandler = new NodeHttpHandler( {
        connectionTimeout: 3000
        , requestTimeout: 10_000
        // The SDK's default is 50 sockets, which caps PutRecord at ~50 / latency calls/s.
        , httpsAgent: new https.Agent( { keepAlive: true, maxSockets: MAX_IN_FLIGHT, maxFreeSockets: 512 } )
        , httpAgent: new http.Agent( { keepAlive: true, maxSockets: MAX_IN_FLIGHT, maxFreeSockets: 512 } )   // local mocks
    } );

    clients = {
        firehose: new FirehoseClient( {
            region: config.region, credentials, maxAttempts: 1, requestHandler
            , ...( process.env.FIREHOSE_ENDPOINT ? { endpoint: process.env.FIREHOSE_ENDPOINT } : {} )   // for local mocks only
        } )
        , cloudwatch: new CloudWatchClient( { region: config.region, credentials } )
    };
    clientsKey = key;
    return clients;
};

const isCredentialError = ( err ) => /Credential|ExpiredToken|UnrecognizedClient|InvalidClientTokenId|SignatureDoesNotMatch|sso/i
    .test( `${ err?.name } ${ err?.message }` );

const describeAwsError = ( err ) => {
    if ( isCredentialError( err ) ) {
        return config.credentialSource === 'env'
            ? `Credentials rejected (${ err.name }): check the keys in .env`
            : credentialSourceChosen
                ? `Credentials unavailable (${ err.name }): run \`aws sso login --profile ${ config.profile }\``
                : `No access keys found in ${ ENV_FILE } (is it saved?). Add AWS_ACCESS_KEY_ID and AWS_SECRET_ACCESS_KEY there.`;
    }
    return `${ err?.name || 'Error' }: ${ err?.message || String( err ) }`;
};

// ---------------------------------------------------------------------------
// Payload generation
// ---------------------------------------------------------------------------

const CROCKFORD = '0123456789ABCDEFGHJKMNPQRSTVWXYZ';
const ulid = () => {
    let t = Date.now();
    let time = '';
    for ( let i = 0; i < 10; i++ ) { time = CROCKFORD[ t % 32 ] + time; t = Math.floor( t / 32 ); }
    const rnd = randomBytes( 16 );
    let tail = '';
    for ( let i = 0; i < 16; i++ ) tail += CROCKFORD[ rnd[ i ] % 32 ];
    return time + tail;
};

// One big pool of random base64 text; records slice from it at random offsets.
const POOL = randomBytes( 6 * MiB ).toString( 'base64' );
const poolSlice = ( n ) => {
    if ( n <= 0 ) return '';
    let out = '';
    while ( out.length < n ) {
        const take = Math.min( n - out.length, POOL.length - 1 );
        const start = Math.floor( Math.random() * ( POOL.length - take ) );
        out += POOL.slice( start, start + take );
    }
    return out;
};

const RUN_TOPIC = 'firehose-throttle-test';

// Row shaped like icehouse-events-plan.md §4. The padding lives inside `resource`
// (a JSON string) so the row still matches the Iceberg schema.
const icehouseRow = ( size, runId ) => {
    const now = new Date().toISOString();
    const build = ( pad ) => JSON.stringify( {
        _id: ulid()
        , topic: RUN_TOPIC
        , resource_identifier: runId
        , resource: JSON.stringify( { test: true, pad } )
        , request_id: randomUUID()
        , created_at: now
        , updated_at: now
    } );
    const base = Buffer.byteLength( build( '' ) );
    return Buffer.from( build( poolSlice( Math.max( 0, size - base ) ) ) );
};

const makeRecord = ( runId ) => (
    config.payload === 'random' ? randomBytes( config.recordBytes ) : icehouseRow( config.recordBytes, runId )
);

// ---------------------------------------------------------------------------
// Run state
// ---------------------------------------------------------------------------

const newBucket = ( second ) => ( {
    second
    , targetPerSec: 0                                       // in config.rateUnit at that moment
    , targetUnit: 'bytes'
    , sentBytes: 0
    , sentRecords: 0
    , acceptedBytes: 0
    , acceptedRecords: 0
    , throttledRecords: 0
    , throttledBytes: 0
    , otherFailedRecords: 0
    , otherFailedBytes: 0
    , retriedRecords: 0
    , calls: 0
    , callErrors: 0
    , callErrorsByName: {}
    , recordErrorsByCode: {}
    , latencies: []
    , p50: null
    , p95: null
    , inFlightMax: 0
    , capBlocked: false
} );

const state = {
    running: false
    , runId: null
    , startedAt: 0
    , stoppedAt: 0
    , stopReason: ''
    , inFlight: 0
    , tokens: 0
    , windowSecond: -1
    , lastSendAt: 0
    , retryQueue: []
    , buckets: new Map()
    , totals: null
    , events: []
};

const emptyTotals = () => ( {
    sentBytes: 0, sentRecords: 0, acceptedBytes: 0, acceptedRecords: 0
    , throttledRecords: 0, otherFailedRecords: 0, calls: 0, callErrors: 0, retriedRecords: 0
} );

const logEvent = ( level, message ) => {
    state.events.unshift( { at: Date.now(), level, message } );
    state.events.length = Math.min( state.events.length, 100 );
};

const elapsedSec = () => ( ( state.running ? Date.now() : state.stoppedAt ) - state.startedAt ) / 1000;
const bucketFor = ( atMs ) => {
    const second = Math.floor( ( atMs - state.startedAt ) / 1000 );
    let b = state.buckets.get( second );
    if ( !b ) {
        b = newBucket( second );
        state.buckets.set( second, b );
        for ( const k of state.buckets.keys() ) {
            if ( k < second - HISTORY_SECONDS ) state.buckets.delete( k );
            else break;
        }
    }
    return b;
};

// The target rate, in the unit the tokens count: records/s or bytes/s.
const currentTargetPerSec = () => {
    const byRecords = config.rateUnit === 'records';
    if ( !config.rampEnabled ) return byRecords ? config.targetRps : config.targetMiBps * MiB;
    const p = Math.min( 1, elapsedSec() / config.rampSeconds );
    return byRecords
        ? config.rampFromRps + ( config.rampToRps - config.rampFromRps ) * p
        : ( config.rampFromMiBps + ( config.rampToMiBps - config.rampFromMiBps ) * p ) * MiB;
};
const toMiBps = ( perSec, unit ) => ( unit === 'records' ? ( perSec * config.recordBytes ) / MiB : perSec / MiB );
const toRps = ( perSec, unit ) => ( unit === 'records' ? perSec : perSec / config.recordBytes );

const chargeFor = ( bytes ) => ( config.chargeMinKiB ? Math.max( bytes, 1024 ) : bytes );
// What one record costs from the token bucket.
const costOf = ( bytes ) => ( config.rateUnit === 'records' ? 1 : chargeFor( bytes ) );
const recordsPerSend = () => ( config.api === 'putRecord' ? 1 : recordsPerCall() );

// ---------------------------------------------------------------------------
// Send loop
// ---------------------------------------------------------------------------

const TICK_MS = 5;
let tickTimer = null;
let lastTickAt = 0;

const buildBatch = ( maxCost ) => {
    const limit = recordsPerSend();
    const records = [];
    let bytes = 0;
    let cost = 0;
    let retried = 0;

    while ( records.length < limit && state.retryQueue.length ) {
        const data = state.retryQueue[ 0 ];
        if ( cost + costOf( data.length ) > maxCost || bytes + data.length > MAX_CALL_BYTES ) break;
        state.retryQueue.shift();
        records.push( data );
        bytes += data.length;
        cost += costOf( data.length );
        retried++;
    }
    while ( records.length < limit ) {
        if ( cost + costOf( config.recordBytes ) > maxCost || bytes + config.recordBytes > MAX_CALL_BYTES ) break;
        const data = makeRecord( state.runId );
        records.push( data );
        bytes += data.length;
        cost += costOf( data.length );
    }
    return { records, bytes, cost, retried };
};

// One Firehose call. PutRecord answers like a one-record PutRecordBatch so both share the bookkeeping.
const putRecords = async ( batch ) => {
    const { firehose } = getClients();
    if ( config.api === 'putRecord' ) {
        const res = await firehose.send( new PutRecordCommand( {
            DeliveryStreamName: config.streamName
            , Record: { Data: batch.records[ 0 ] }
        } ) );
        return { FailedPutCount: 0, RequestResponses: [ { RecordId: res.RecordId } ] };
    }
    return firehose.send( new PutRecordBatchCommand( {
        DeliveryStreamName: config.streamName
        , Records: batch.records.map( ( Data ) => ( { Data } ) )
    } ) );
};

const sendBatch = async ( batch ) => {
    const startedAt = Date.now();
    const b = bucketFor( startedAt );
    b.calls++;
    b.sentBytes += batch.bytes;
    b.sentRecords += batch.records.length;
    b.retriedRecords += batch.retried;
    state.totals.calls++;
    state.totals.sentBytes += batch.bytes;
    state.totals.sentRecords += batch.records.length;
    state.totals.retriedRecords += batch.retried;

    state.inFlight++;
    b.inFlightMax = Math.max( b.inFlightMax, state.inFlight );
    const runId = state.runId;

    try {
        const res = await putRecords( batch );
        if ( runId !== state.runId ) return;

        const done = bucketFor( Date.now() );
        done.latencies.push( Date.now() - startedAt );
        const responses = res.RequestResponses || [];
        responses.forEach( ( r, i ) => {
            const size = batch.records[ i ].length;
            if ( !r.ErrorCode ) {
                done.acceptedBytes += size;
                done.acceptedRecords++;
                state.totals.acceptedBytes += size;
                state.totals.acceptedRecords++;
                return;
            }
            done.recordErrorsByCode[ r.ErrorCode ] = ( done.recordErrorsByCode[ r.ErrorCode ] || 0 ) + 1;
            if ( r.ErrorCode === 'ServiceUnavailableException' ) {
                done.throttledRecords++;
                done.throttledBytes += size;
                state.totals.throttledRecords++;
            } else {
                done.otherFailedRecords++;
                done.otherFailedBytes += size;
                state.totals.otherFailedRecords++;
            }
            if ( config.retryFailed && state.retryQueue.length < MAX_RETRY_QUEUE ) state.retryQueue.push( batch.records[ i ] );
        } );
        if ( res.FailedPutCount && done.throttledRecords && Math.random() < 0.05 ) {
            const sample = responses.find( ( r ) => r.ErrorCode );
            logEvent( 'warn', `Per-record failures: ${ res.FailedPutCount }/${ batch.records.length } (${ sample?.ErrorCode }: ${ sample?.ErrorMessage })` );
        }
    } catch ( err ) {
        if ( runId !== state.runId ) return;
        const done = bucketFor( Date.now() );
        done.latencies.push( Date.now() - startedAt );
        done.callErrors++;
        state.totals.callErrors++;
        const name = err?.name || 'Error';
        done.callErrorsByName[ name ] = ( done.callErrorsByName[ name ] || 0 ) + 1;

        const isThrottle = /ServiceUnavailable|Throttl|LimitExceeded|SlowDown/i.test( `${ name } ${ err?.message }` );
        if ( isThrottle ) {
            done.throttledRecords += batch.records.length;
            done.throttledBytes += batch.bytes;
            state.totals.throttledRecords += batch.records.length;
        } else {
            done.otherFailedRecords += batch.records.length;
            done.otherFailedBytes += batch.bytes;
            state.totals.otherFailedRecords += batch.records.length;
        }
        if ( config.retryFailed ) {
            for ( const r of batch.records ) if ( state.retryQueue.length < MAX_RETRY_QUEUE ) state.retryQueue.push( r );
        }

        if ( isCredentialError( err ) || /ResourceNotFound|AccessDenied|InvalidArgument/.test( name ) ) {
            logEvent( 'error', describeAwsError( err ) );
            stopRun( describeAwsError( err ) );
        } else if ( !isThrottle ? Math.random() < 0.2 : Math.random() < ( config.api === 'putRecord' ? 0.002 : 0.05 ) ) {
            logEvent( isThrottle ? 'warn' : 'error', `Call failed: ${ describeAwsError( err ) }` );
        }
    } finally {
        if ( runId === state.runId ) state.inFlight--;
    }
};

const tick = () => {
    if ( !state.running ) return;
    const now = Date.now();
    const dt = ( now - lastTickAt ) / 1000;
    lastTickAt = now;

    if ( elapsedSec() >= config.maxDurationSec ) {
        stopRun( `Reached max duration (${ config.maxDurationSec }s)` );
        return;
    }

    const rate = currentTargetPerSec();
    const recordCost = costOf( config.recordBytes );
    const callCost = recordsPerSend() * recordCost;
    const b = bucketFor( now );
    b.targetPerSec = rate;
    b.targetUnit = config.rateUnit;

    if ( config.pacing === 'window' ) {
        // semaphores-ms style: a fixed 1-second window that refills to the full budget
        // and is spent as fast as possible.
        const second = Math.floor( ( now - state.startedAt ) / 1000 );
        if ( second !== state.windowSecond ) {
            state.windowSecond = second;
            state.tokens = rate;
        }
    } else {
        // Token bucket: smooth spend, at most one call's worth (or 100 ms) of burst.
        state.tokens = Math.min( state.tokens + rate * dt, Math.max( callCost, rate * 0.1 ) );
    }

    const single = config.api === 'putRecord';
    while ( state.tokens >= recordCost ) {
        if ( state.inFlight >= config.maxInFlight ) { b.capBlocked = true; break; }
        const fullCall = state.tokens >= callCost;
        const flushDue = now - state.lastSendAt >= config.flushMs;
        if ( !single && !fullCall && !flushDue && config.pacing === 'smooth' ) break;

        const batch = buildBatch( Math.min( state.tokens, single ? recordCost : Infinity ) );
        if ( !batch.records.length ) break;

        state.tokens -= batch.cost;
        state.lastSendAt = now;
        sendBatch( batch );
        if ( !single && !fullCall ) break;
    }

    tickTimer = setTimeout( tick, TICK_MS );
};

// ---------------------------------------------------------------------------
// Run history (runs.json), so old runs can be found in CloudWatch later
// ---------------------------------------------------------------------------

const loadSavedRuns = () => {
    try { return existsSync( RUNS_FILE ) ? JSON.parse( readFileSync( RUNS_FILE, 'utf8' ) ) : []; } catch { return []; }
};
const savedRuns = loadSavedRuns();

const saveRun = () => {
    const seconds = [ ...state.buckets.values() ];
    const peakSent = Math.max( 0, ...seconds.map( ( b ) => b.sentBytes ) ) / MiB;
    const peakTarget = Math.max( 0, ...seconds.map( ( b ) => toMiBps( b.targetPerSec, b.targetUnit ) ) );
    const peakTargetRps = Math.max( 0, ...seconds.map( ( b ) => toRps( b.targetPerSec, b.targetUnit ) ) );
    const peakSentRps = Math.max( 0, ...seconds.map( ( b ) => b.sentRecords ) );
    const peakCalls = Math.max( 0, ...seconds.map( ( b ) => b.calls ) );
    savedRuns.push( {
        runId: state.runId
        , streamName: config.streamName
        , region: config.region
        , startedAt: state.startedAt
        , endedAt: state.stoppedAt
        , stopReason: state.stopReason
        , settings: {
            api: config.api
            , rateUnit: config.rateUnit
            , targetRps: config.targetRps
            , rampFromRps: config.rampFromRps
            , rampToRps: config.rampToRps
            , targetMiBps: config.targetMiBps
            , rampEnabled: config.rampEnabled
            , rampFromMiBps: config.rampFromMiBps
            , rampToMiBps: config.rampToMiBps
            , rampSeconds: config.rampSeconds
            , pacing: config.pacing
            , recordBytes: config.recordBytes
            , recordsPerCall: recordsPerCall()
            , maxInFlight: config.maxInFlight
            , chargeMinKiB: config.chargeMinKiB
            , retryFailed: config.retryFailed
        }
        , peakTargetMiBps: peakTarget
        , peakTargetRps
        , peakSentMiBps: peakSent
        , peakSentRps
        , peakCallsPerSec: peakCalls
        , totals: state.totals
    } );
    if ( savedRuns.length > MAX_SAVED_RUNS ) savedRuns.splice( 0, savedRuns.length - MAX_SAVED_RUNS );
    writeSavedRuns();
};

function writeSavedRuns () {
    try { writeFileSync( RUNS_FILE, JSON.stringify( savedRuns, null, 2 ) ); } catch ( err ) { logEvent( 'error', `Could not save run history: ${ err.message }` ); }
}

const startRun = () => {
    if ( state.running ) return { ok: false, error: 'Already running' };
    if ( !config.streamName ) return { ok: false, error: 'Pick a stream first' };
    if ( /prod/i.test( config.streamName ) && !config.allowProd ) {
        return { ok: false, error: `"${ config.streamName }" looks like a prod stream. Tick "Allow prod-looking stream" to confirm.` };
    }
    refreshEnv( true );
    if ( config.credentialSource === 'env' && !hasEnvKeys() ) {
        return { ok: false, error: 'No access keys found. Add AWS_ACCESS_KEY_ID / AWS_SECRET_ACCESS_KEY to .env and restart.' };
    }

    Object.assign( state, {
        running: true
        , runId: `run-${ new Date().toISOString().replace( /[:.]/g, '-' ) }`
        , startedAt: Date.now()
        , stoppedAt: 0
        , stopReason: ''
        , inFlight: 0
        , tokens: 0
        , windowSecond: -1
        , lastSendAt: 0
        , retryQueue: []
        , buckets: new Map()
        , totals: emptyTotals()
    } );
    lastTickAt = Date.now();
    logEvent( 'info', `Started ${ state.runId } → ${ config.streamName } (${ credentialDescription() }, ${ config.region })` );
    tick();
    return { ok: true };
};

function stopRun ( reason = 'Stopped by user' ) {
    if ( !state.running ) return;
    state.running = false;
    state.stoppedAt = Date.now();
    state.stopReason = reason;
    clearTimeout( tickTimer );
    logEvent( 'info', `Stopped: ${ reason }` );
    // Save now (survives a quick restart), and again once in-flight calls have settled.
    // `totals` is the live object, so the second write has the final numbers.
    saveRun();
    setTimeout( writeSavedRuns, 11_000 );
}

// ---------------------------------------------------------------------------
// Snapshot for the dashboard
// ---------------------------------------------------------------------------

const percentile = ( sorted, p ) => ( sorted.length ? sorted[ Math.min( sorted.length - 1, Math.floor( p * sorted.length ) ) ] : null );

let lastEnvRefresh = 0;
const snapshot = () => {
    if ( Date.now() - lastEnvRefresh > 5000 ) { lastEnvRefresh = Date.now(); refreshEnv(); }
    const nowSecond = state.startedAt ? Math.floor( ( ( state.running ? Date.now() : state.stoppedAt ) - state.startedAt ) / 1000 ) : -1;
    const seconds = [ ...state.buckets.values() ]
        .filter( ( b ) => b.second < nowSecond || !state.running )
        .map( ( b ) => {
            // Latencies land in the second the call finished, so a past second is final:
            // work out its percentiles once and free the samples (up to ~3k per second).
            if ( b.latencies.length ) {
                const lat = b.latencies.sort( ( x, y ) => x - y );
                b.p50 = percentile( lat, 0.5 );
                b.p95 = percentile( lat, 0.95 );
                if ( b.second < nowSecond ) b.latencies = [];
            }
            return {
                second: b.second
                , targetMiBps: toMiBps( b.targetPerSec, b.targetUnit )
                , targetRps: toRps( b.targetPerSec, b.targetUnit )
                , sentMiBps: b.sentBytes / MiB
                , acceptedMiBps: b.acceptedBytes / MiB
                , throttledMiBps: b.throttledBytes / MiB
                , otherFailedMiBps: b.otherFailedBytes / MiB
                , sentRecords: b.sentRecords
                , acceptedRecords: b.acceptedRecords
                , throttledRecords: b.throttledRecords
                , otherFailedRecords: b.otherFailedRecords
                , retriedRecords: b.retriedRecords
                , calls: b.calls
                , callErrors: b.callErrors
                , callErrorsByName: b.callErrorsByName
                , recordErrorsByCode: b.recordErrorsByCode
                , p50: b.p50
                , p95: b.p95
                , inFlightMax: b.inFlightMax
                , capBlocked: b.capBlocked
            };
        } );

    return {
        running: state.running
        , runId: state.runId
        , elapsedSec: state.startedAt ? elapsedSec() : 0
        , stopReason: state.stopReason
        , inFlight: state.inFlight
        , retryQueue: state.retryQueue.length
        , currentTargetMiBps: state.running ? toMiBps( currentTargetPerSec(), config.rateUnit ) : null
        , currentTargetRps: state.running ? toRps( currentTargetPerSec(), config.rateUnit ) : null
        , recordsPerCall: recordsPerSend()
        , totals: state.totals
        , seconds
        , events: state.events.slice( 0, 30 )
        , config
        , credentials: { source: config.credentialSource, description: credentialDescription(), envKeysPresent: hasEnvKeys() }
    };
};

// ---------------------------------------------------------------------------
// AWS lookups
// ---------------------------------------------------------------------------

const listStreams = async () => {
    const names = [];
    let ExclusiveStartDeliveryStreamName;
    for ( let i = 0; i < 20; i++ ) {
        const res = await getClients().firehose.send( new ListDeliveryStreamsCommand( { Limit: 100, ExclusiveStartDeliveryStreamName } ) );
        names.push( ...( res.DeliveryStreamNames || [] ) );
        if ( !res.HasMoreDeliveryStreams ) break;
        ExclusiveStartDeliveryStreamName = names.at( -1 );
    }
    return names;
};

const describeStream = async ( name ) => {
    const res = await getClients().firehose.send( new DescribeDeliveryStreamCommand( { DeliveryStreamName: name } ) );
    const d = res.DeliveryStreamDescription;
    const dest = d.Destinations?.[ 0 ] || {};
    const destinationType = Object.keys( dest ).find( ( k ) => k.endsWith( 'DestinationDescription' ) )?.replace( 'DestinationDescription', '' ) || 'unknown';
    const s3 = dest.ExtendedS3DestinationDescription || dest.S3DestinationDescription || dest.IcebergDestinationDescription?.S3DestinationDescription;
    return {
        name: d.DeliveryStreamName
        , status: d.DeliveryStreamStatus
        , type: d.DeliveryStreamType
        , destinationType
        , errorOutputPrefix: s3?.ErrorOutputPrefix || null
        , bucket: s3?.BucketARN || null
        , createdAt: d.CreateTimestamp
    };
};

const CW_METRICS = [
    [ 'incomingBytes', 'IncomingBytes', 'Sum' ]
    , [ 'incomingRecords', 'IncomingRecords', 'Sum' ]
    , [ 'incomingPutRequests', 'IncomingPutRequests', 'Sum' ]
    , [ 'throttledRecords', 'ThrottledRecords', 'Sum' ]
    , [ 'bytesPerSecondLimit', 'BytesPerSecondLimit', 'Maximum' ]
    , [ 'recordsPerSecondLimit', 'RecordsPerSecondLimit', 'Maximum' ]
    , [ 'putRequestsPerSecondLimit', 'PutRequestsPerSecondLimit', 'Maximum' ]
];

// Period grows with the span so long views stay readable. CloudWatch keeps 1-minute
// data for 15 days, 5-minute data for 63 days, then 1-hour data.
const periodFor = ( minutes, startMs ) => {
    const ageDays = ( Date.now() - startMs ) / 86_400_000;
    const byAge = ageDays > 63 ? 3600 : ageDays > 15 ? 300 : 60;
    const bySpan = minutes <= 360 ? 60 : minutes <= 720 ? 120 : minutes <= 1440 ? 300 : minutes <= 4320 ? 900 : 3600;
    return Math.max( byAge, bySpan );
};

const cloudwatch = async ( startMs, endMs, streamName ) => {
    const period = periodFor( ( endMs - startMs ) / 60_000, startMs );
    const end = new Date( Math.ceil( endMs / ( period * 1000 ) ) * period * 1000 );
    const start = new Date( Math.floor( startMs / ( period * 1000 ) ) * period * 1000 );
    const rows = new Map();
    let NextToken;

    do {
        const res = await getClients().cloudwatch.send( new GetMetricDataCommand( {
            StartTime: start
            , EndTime: end
            , ScanBy: 'TimestampAscending'
            , NextToken
            , MetricDataQueries: CW_METRICS.map( ( [ id, metric, stat ] ) => ( {
                Id: id.toLowerCase()
                , Label: id
                , MetricStat: {
                    Metric: { Namespace: 'AWS/Firehose', MetricName: metric, Dimensions: [ { Name: 'DeliveryStreamName', Value: streamName } ] }
                    , Period: period
                    , Stat: stat
                }
            } ) )
        } ) );

        for ( const r of res.MetricDataResults || [] ) {
            ( r.Timestamps || [] ).forEach( ( ts, i ) => {
                const key = new Date( ts ).getTime();
                const row = rows.get( key ) || { minute: key };
                row[ r.Label ] = r.Values[ i ];
                rows.set( key, row );
            } );
        }
        NextToken = res.NextToken;
    } while ( NextToken );

    return {
        period
        , start: start.getTime()
        , end: end.getTime()
        , rows: [ ...rows.values() ].sort( ( a, b ) => a.minute - b.minute )
    };
};

// ---------------------------------------------------------------------------
// HTTP
// ---------------------------------------------------------------------------

const sendJson = ( res, status, body ) => {
    res.writeHead( status, { 'content-type': 'application/json' } );
    res.end( JSON.stringify( body ) );
};

const readBody = async ( req ) => {
    let raw = '';
    for await ( const chunk of req ) raw += chunk;
    return raw ? JSON.parse( raw ) : {};
};

const sseClients = new Set();
setInterval( () => {
    if ( !sseClients.size ) return;
    const data = `data: ${ JSON.stringify( snapshot() ) }\n\n`;
    for ( const res of sseClients ) res.write( data );
}, 1000 );

const server = http.createServer( async ( req, res ) => {
    const url = new URL( req.url, `http://${ req.headers.host }` );
    try {
        if ( req.method === 'GET' && ( url.pathname === '/' || url.pathname === '/index.html' ) ) {
            res.writeHead( 200, { 'content-type': 'text/html; charset=utf-8' } );
            res.end( await readFile( path.join( DIR, 'public', 'index.html' ) ) );
            return;
        }
        if ( req.method === 'GET' && url.pathname === '/api/events' ) {
            res.writeHead( 200, { 'content-type': 'text/event-stream', 'cache-control': 'no-cache', connection: 'keep-alive' } );
            res.write( `data: ${ JSON.stringify( snapshot() ) }\n\n` );
            sseClients.add( res );
            req.on( 'close', () => sseClients.delete( res ) );
            return;
        }
        if ( req.method === 'POST' && url.pathname === '/api/config' ) {
            applyConfig( await readBody( req ) );
            return sendJson( res, 200, { ok: true, config } );
        }
        if ( req.method === 'POST' && url.pathname === '/api/start' ) {
            const result = startRun();
            return sendJson( res, result.ok ? 200 : 400, result );
        }
        if ( req.method === 'POST' && url.pathname === '/api/stop' ) {
            stopRun();
            return sendJson( res, 200, { ok: true } );
        }
        if ( req.method === 'GET' && url.pathname === '/api/streams' ) {
            return sendJson( res, 200, { ok: true, streams: await listStreams() } );
        }
        if ( req.method === 'GET' && url.pathname === '/api/describe' ) {
            return sendJson( res, 200, { ok: true, stream: await describeStream( url.searchParams.get( 'name' ) || config.streamName ) } );
        }
        if ( req.method === 'GET' && url.pathname === '/api/cloudwatch' ) {
            const streamName = url.searchParams.get( 'stream' ) || config.streamName;
            if ( !streamName ) return sendJson( res, 400, { ok: false, error: 'No stream selected' } );
            const from = Number( url.searchParams.get( 'from' ) );
            const to = Number( url.searchParams.get( 'to' ) );
            let startMs, endMs;
            if ( from && to && to > from ) {
                startMs = from;
                endMs = Math.min( to, Date.now() );
            } else {
                const minutes = Math.min( 14 * 1440, Math.max( 5, Number( url.searchParams.get( 'minutes' ) ) || 30 ) );
                endMs = Date.now();
                startMs = endMs - minutes * 60_000;
            }
            if ( endMs - startMs > 14 * 86_400_000 ) startMs = endMs - 14 * 86_400_000;
            if ( endMs - startMs < 60_000 ) return sendJson( res, 400, { ok: false, error: 'Range must be at least 1 minute and not in the future' } );
            return sendJson( res, 200, { ok: true, ...( await cloudwatch( startMs, endMs, streamName ) ) } );
        }
        if ( req.method === 'GET' && url.pathname === '/api/runs' ) {
            return sendJson( res, 200, { ok: true, runs: savedRuns.slice().reverse() } );
        }
        sendJson( res, 404, { ok: false, error: 'Not found' } );
    } catch ( err ) {
        sendJson( res, 500, { ok: false, error: describeAwsError( err ) } );
    }
} );

server.listen( PORT, '127.0.0.1', () => {
    console.log( `Firehose throttle lab on http://localhost:${ PORT }` );
    console.log( `Credentials: ${ credentialDescription() } · region ${ config.region }` );
} );

const shutdown = () => { stopRun( 'Server shutting down' ); server.close(); process.exit( 0 ); };
process.on( 'SIGINT', shutdown );
process.on( 'SIGTERM', shutdown );
