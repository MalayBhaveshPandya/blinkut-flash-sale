import pg from 'pg';

const {Pool} = pg;
/**
 * Creating a tuned PostgreSQL connection pool
 * Keeping max connections small per replica so that we don't overwhelm the database with too many connections
 * 
 */
export function createDbPool({
    connectionString=process.env.DATABASE_URL,
    max=Number(process.env.DB_POLL_MAX||15),
    logger,
}={}){

    if(!connectionString){
        throw new Error('Missing connection string for database pool');
    }

    const pool=new Pool({
        connectionString,
        max,
        idleTimeoutMillis:30_000,
        connectionTimeoutMillis:2_000,
        options:'-c statement_timeout=5000 -c idle_in_transaction_session_timeout=5000',
    });

    pool.on('error',(err)=>{
        if(logger){
            logger.error({err},'Unexpected error on idle database client');
        }else{
            console.error('Unexpected error on idle database client',err);
        }
    });

    return pool;
}

/**
 * Running a callback inside a short-lived database transaction
 * Never performing external HTTP calls or slow I/O inside 'fn' while holding a DB connection
 */

export async function withTransaction(pool,fn){
    const client=await pool.connect();
    let clientBroken=false;
    try{
        await client.query('BEGIN');
        const result=await fn(client);
        await client.query('COMMIT');
        return result;
    }catch(err){
        try{
            await client.query('ROLLBACK');
        }catch(rollbackErr){
            clientBroken=rollbackErr;
        }
        throw err;
    }finally{
        client.release(clientBroken||undefined);
    }
}

export function getPoolStats(pool){
    return{
        totalCount:pool.totalCount,
        idleCount:pool.idleCount,
        waitingCount:pool.waitingCount,
    }
}