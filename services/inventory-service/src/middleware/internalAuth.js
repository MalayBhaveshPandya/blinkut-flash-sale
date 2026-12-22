import {timingSafeEqual} from 'node:crypto';

export async function requireInternalAuth(req,res){
    const expected=process.env.INTERNAL_SERVICE_SECRET;
    if(!expected){
        req.log.error('INTERNAL_SERVICE_SECRET is not configured');
        return reply.code(500).send({error:'Internal auth misconfigured'});
    }
    const provided=req.headers['x-internal-token'];
    if(typeof provided!=='string'){
        return res.code(401).send({error:'Missing internal service token'});
    }
    const expectedBuf=Buffer.from(expected);
    const providedBuf=Buffer.from(provided);
    if(expectedBuf.length!==providedBuf.length || !timingSafeEqual(expectedBuf,providedBuf)){
        return res.code(401).send({error:'Invalid internal service token'});
    }
}