import {extractBearerToken,verifyToken} from "@blinkut/shared";

export async function requireAuth(req,res){
    const token=extractBearerToken(req.headers.authorization);
    if(!token){
        return res.code(401).json({error:"Missing or malformed Authorization header"});
    }
    try{
        req.user=verifyToken(token);
    }catch(err){
        req.log.warn({err},'JWT verification failed');
        return res.code(401).json({error:"Invalid or expired token"});
    }
}