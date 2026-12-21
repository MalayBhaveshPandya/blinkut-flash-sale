import jwt from 'jsonwebtoken';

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