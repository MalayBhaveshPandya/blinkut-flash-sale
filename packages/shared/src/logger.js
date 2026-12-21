import pino from 'pino';
import {AsyncLocalStorage} from 'node:async_hooks';
import {randomUUID} from 'node:crypto';

export const correlationStorage=new AsyncLocalStorage();

export function getCorrelationId(){
    return correlationStorage.getStore()?.correlationId??null;
}

export function runWithCorrelation(correlationId,fn){
    const id=correlationId||randomUUID();
    return correlationStorage.run({correlationId:id},fn);
}

export function createLogger(serviceName){
    return pino({
        level:process.env.LOG_LEVEL||'info',
        base:{service:serviceName,pid:process.pid},
        timestamp:pino.stdTimeFunctions.isoTime,
        redact:{
            paths:[
                'req.headers.authorization',
                '*.authorization',
                '*.token',
                '*.password',
            ],
            censor:'[REDACTED]',
        },
        mixin(){
            const correlationId=getCorrelationId();
            return correlationId?{correlationId}:{};
        },
    });
}