import jwt from 'jsonwebtoken';
import { createHmac, timingSafeEqual } from 'node:crypto';

const ALGORITHM='HS256';

function getJwtSecret(){
    const secret=process.env.JWT_SECRET;
    if(!secret){
        throw new Error('Missing JWT secret');
    }
    return secret;
}

export function signUserToken(userId,extraClaims={},expiresIn='2h'){
    return jwt.sign({...extraClaims,sub:userId},getJwtSecret(),{
        algorithm:ALGORITHM,
        expiresIn,
    });
}

export function verifyToken(token){
    const payload=jwt.verify(token,getJwtSecret(),{
        algorithms:[ALGORITHM]
    }); 
    if(!payload||typeof payload!=='object'||!payload.sub){
        throw new Error('Invalid token payload: missing subject');
    }
    return {
        userId:String(payload.sub),
        claims:payload,
    };
}

export function extractBearerToken(authorizationHeader){
    if(!authorizationHeader||typeof authorizationHeader!=='string'){
        return null;
    }
    const parts=authorizationHeader.split(' ');
    if(
        parts.length!==2||
        parts[0].toLowerCase()!=='bearer'||
        !parts[1].trim()
    ){
        return null;
    }
    return parts[1].trim();
}

function getQueueTokenSecret(){
    const secret=process.env.QUEUE_TOKEN_SECRET||process.env.JWT_SECRET;
    if(!secret){
        throw new Error('Missing QUEUE_TOKEN_SECRET or JWT_SECRET');
    }
    return secret;
}

export function signQueueToken({userId,storeId,productId,ttlSeconds=120}){
    const exp=Math.floor(Date.now()/1000)+Number(ttlSeconds);
    const payloadB64=Buffer.from(
        JSON.stringify({user_id:userId,store_id:storeId,product_id:productId,exp}),
        'utf8'
    ).toString('base64url');
    const sigB64=createHmac('sha256',getQueueTokenSecret())
        .update(payloadB64)
        .digest('base64url');
    return `${payloadB64}.${sigB64}`;
}

export function verifyQueueToken(token){
    if(typeof token!=='string'||!token.includes('.')){
        throw new Error('Malformed queue token');
    }
    const dotIdx=token.indexOf('.');
    const payloadB64=token.slice(0,dotIdx);
    const sigB64=token.slice(dotIdx+1);
    if(!payloadB64||!sigB64){
        throw new Error('Malformed queue token');
    }
    const expectedSig=createHmac('sha256',getQueueTokenSecret())
        .update(payloadB64)
        .digest('base64url');
    const expectedBuf=Buffer.from(expectedSig,'utf8');
    const providedBuf=Buffer.from(sigB64,'utf8');
    if(expectedBuf.length!==providedBuf.length||!timingSafeEqual(expectedBuf,providedBuf)){
        throw new Error('Invalid queue token signature');
    }
    const payload=JSON.parse(Buffer.from(payloadB64,'base64url').toString('utf8'));
    if(!payload||typeof payload!=='object'||!payload.exp||payload.exp<Math.floor(Date.now()/1000)){
        throw new Error('Expired queue token');
    }
    return payload;
}