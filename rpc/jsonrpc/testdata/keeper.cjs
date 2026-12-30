'use strict';

const assert = require('node:assert/strict');
const http = require('node:http');
const { createHash } = require('node:crypto');
const { createRequire } = require('node:module');
const { resolve } = require('node:path');
const { compileFunction } = require('node:vm');
const fixture = require('./keeper.json');
const [keeperDir, hit, miss, dropped] = process.argv.slice(2);
const keeperPath = resolve(keeperDir, 'ethInteractor.js');
const keeperSource = require('node:fs').readFileSync(keeperPath, 'utf8');
const requireKeeper = createRequire(keeperPath);
const Web3 = requireKeeper('web3');
const abi = requireKeeper('./abi/VerusDelegator.json');

function loadKeeper(web3, address) {
    const cache = new Map();
    const requireReplay = (name) => {
        if (name === './confFile.js') return {};
        if (name === './cache/apicalls') {
            return {
                getCachedApi: async (key) => cache.get(key),
                setCachedApi: async (value, key) => cache.set(key, JSON.stringify(value)),
                clearCachedApis: async () => cache.clear(),
                clearCachedBlocks: async () => {},
            };
        }
        return requireKeeper(name);
    };
    const initialize = compileFunction(keeperSource + `
        InteractorConfig.init('VRSC');
        settings = { delegatorcontractaddress: replayAddress };
        web3 = replayWeb3;
        delegatorContract = replayContract;
    `, ['require', 'exports', 'replayWeb3', 'replayAddress', 'replayContract'], { filename: keeperPath });
    const exports = {};
    initialize(requireReplay, exports, web3, address, new web3.eth.Contract(abi, address));
    return exports;
}

// Use the test-owned loopback socket even on hosts configured with an HTTP proxy.
function postProof(endpoint, payload) {
    assert.match(endpoint, /^http:\/\/127\.0\.0\.1:\d+$/);
    return new Promise((resolve, reject) => {
        const request = http.request(endpoint, {
            method: 'POST',
            agent: false,
            headers: { 'Content-Type': 'application/json' },
        }, response => {
            const chunks = [];
            response.on('error', reject);
            response.on('data', chunk => chunks.push(chunk));
            response.on('end', () => {
                try {
                    assert.equal(response.statusCode, 200);
                    resolve(JSON.parse(Buffer.concat(chunks).toString()));
                } catch (error) {
                    reject(error);
                }
            });
        });
        request.on('error', reject);
        request.end(JSON.stringify(payload));
    });
}

async function replay(mode) {
    const callData = Object.keys(fixture.calls);
    const proofKeys = Object.keys(fixture.proofs);
    const exportMethods = [
        'eth_getBlockByNumber',
        ...callData.map(() => 'eth_call'),
        ...proofKeys.map(() => 'eth_getProof'),
    ];
    let methodOrder, proofs, requestIndex, callIndex, failure, rejection;
    let providerError;
    const provider = {
        async send(payload, respond) {
            const { method, params, id } = payload;
            try {
                assert.equal(method, methodOrder[requestIndex++]);
                let result;
                switch (method) {
                    case 'net_listening':
                        assert.deepEqual(params, []);
                        result = true;
                        break;
                    case 'eth_getBlockByNumber':
                        assert.deepEqual(params, [fixture.header.number, false]);
                        result = fixture.header;
                        break;
                    case 'eth_call': {
                        const [request, height] = params;
                        assert.equal(request.to.toLowerCase(), fixture.address.toLowerCase());
                        assert.equal(height, 'latest');
                        assert.equal(request.data, callData[callIndex++]);
                        result = fixture.calls[request.data];
                        break;
                    }
                    case 'eth_getProof': {
                        const [address, keys, height] = params;
                        const key = proofKeys[proofs.length];
                        assert.equal(address.toLowerCase(), fixture.address.toLowerCase());
                        assert.deepEqual(keys, [key]);
                        assert.equal(height, fixture.header.number);
                        if (mode === 'recorded') {
                            result = fixture.proofs[key];
                            proofs.push(structuredClone(result));
                            break;
                        }
                        const reject = proofs.length === 1 ? failure : undefined;
                        if (reject === 'dropped') {
                            let disconnect;
                            await assert.rejects(postProof(dropped, payload), error => {
                                assert.equal(error.code, 'ECONNRESET');
                                disconnect = error;
                                return true;
                            });
                            rejection = disconnect.message;
                            respond(disconnect);
                            return;
                        }
                        // Keep Web3's original payload, including its selector and ID.
                        const wire = reject === 'unsupported'
                            ? { jsonrpc: '2.0', id, error: { code: -32601, message: 'eth_getProof is not available' } }
                            : await postProof(reject === 'pruned' ? miss : hit, payload);
                        assert.equal(wire.jsonrpc, '2.0');
                        assert.equal(wire.id, id);
                        if (reject) {
                            assert.equal(wire.error.code, reject === 'pruned' ? 4444 : -32601);
                            assert.ok(!('result' in wire));
                            rejection = 'Returned error: ' + wire.error.message;
                        } else {
                            assert.ok(!('error' in wire));
                            assert.deepEqual(wire.result, fixture.proofs[key]);
                            proofs.push(structuredClone(wire.result));
                        }
                        // Web3 owns the callback result, which may be a rejected PromiEvent.
                        respond(null, wire);
                        return;
                    }
                    default:
                        assert.fail(`Unexpected RPC method ${method}`);
                }
                respond(null, { jsonrpc: '2.0', id, result: structuredClone(result) });
            } catch (error) {
                providerError = error;
                respond(error);
            }
        },
    };
    const keeper = loadKeeper(new Web3(provider), fixture.address);
    const args = [keeper.InteractorConfig.verusSystemId, fixture.heightstart, fixture.heightend];
    async function getExports(methods, fail) {
        methodOrder = methods;
        failure = fail;
        proofs = [];
        requestIndex = callIndex = 0;
        const response = await keeper.getExports(args);
        if (providerError) throw providerError;
        assert.equal(requestIndex, methodOrder.length);
        return response;
    }

    const firstRequest = ['net_listening', ...exportMethods];
    let response;
    if (mode === 'recorded' || mode === 'archived') {
        response = await getExports(firstRequest);
    } else {
        const failed = await getExports(firstRequest, mode);
        assert.ok(rejection);
        assert.equal(proofs.length, 1);
        assert.deepEqual(failed, { result: { error: true, message: rejection } });
        response = await getExports(exportMethods);
        assert.deepEqual(await getExports(['eth_getBlockByNumber']), response);
        return response.result;
    }

    const { result } = response;
    assert.ok(Array.isArray(result), JSON.stringify(result));
    assert.equal(result.length, 2);
    assert.equal(proofs.length, result.length);
    for (const [index, output] of result.entries()) {
        assert.match(output.txid, /^[0-9a-f]{64}$/i);
        assert.match(output.partialtransactionproof, /^(?:[0-9a-f]{2})+$/i);
        assert.ok(output.exportinfo);
        assert.ok(output.transfers.length > 0);
        const { address, storageProof } = proofs[index];
        assert.equal(address.toLowerCase(), fixture.address.toLowerCase());
        assert.equal(storageProof.length, 1);
        assert.equal(storageProof[0].key, proofKeys[index]);
        const exportHash = Buffer.from(output.txid, 'hex').reverse().toString('hex');
        assert.notEqual(BigInt(storageProof[0].value), 0n);
        assert.equal(BigInt(storageProof[0].value), BigInt('0x' + exportHash));
    }
    return result;
}

async function main() {
    assert.equal(Number(fixture.header.number), fixture.heightend);
    const recorded = await replay('recorded');
    assert.equal(createHash('sha256').update(JSON.stringify(recorded)).digest('hex'),
        'af6ae973a1df38fc17babec86bbe57e27044936bd767e8ebabf3e143384e9364');
    assert.deepEqual(await replay('archived'), recorded);
    for (const failure of ['pruned', 'unsupported', 'dropped']) {
        assert.deepEqual(await replay(failure), recorded, failure);
    }
    console.log('Keeper replay passed');
}

main().catch((error) => {
    console.error(error);
    process.exitCode = 1;
});
