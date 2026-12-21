import {randomUUID}from 'node:crypto';
import {withTransaction,signUserToken,getCorrelationId}from '@blinkut/shared';

const evalSetupSchema={
    body:{
        type:'object',
        required:['store_id','product_id','stock','users'],
        additionalProperties:false,
        properties:{
            store_id:{type:'string',minLength:1},
            product_id:{type:'string',minLength:1},
            stock:{type:'integer',minimum:0},
            users:{
                anyOf:[
                    {type:'integer',minimum:1,maximum:10000},
                    {
                        type:'array',
                        minItems:1,
                        items:{
                            anyOf:[
                                {type: 'string',minLength:1},
                                {
                                    type:'object',
                                    required:['id'],
                                    properties:{
                                        id:{
                                            type:'string',
                                            minLength:1
                                        }
                                    },
                                },
                            ],
                        },
                    },
                ],
            },
        },
    },
};

function normalizeUserIds(usersInput){
    if(typeof usersInput==='number'){
        const batch=randomUUID().slice(0,8);
        return Array.from({length:usersInput},(_,i)=>`eval-user-${batch}-${i+1}`);
    }
    return usersInput.map((u)=>typeof u==='string'?u:u.id);
}

export async function evalRoutes(app,{pool}){
    if(process.env.ENABLE_EVAL_HOOK!=='true'){
        app.log.info('Eval hook disabled (ENABLE_EVAL_HOOK not set to true)');
        return;
    }
    app.post('/api/eval/setup',{schema:evalSetupSchema},async(req,res)=>{
        const {store_id,product_id,stock,users:usersInput}=req.body;
        const userIds=normalizeUserIds(usersInput);
        const correlationId=getCorrelationId()||req.id;

    const seeded=await withTransaction(pool,async (client)=>{
        // 1. Release stale active reservations for this SKU so TTL sweeper doesn't corrupt fresh stock
        await client.query(
            `UPDATE reservations
            SET status='RELEASED'
            WHERE store_id=$1 AND product_id=$2 AND status='RESERVED'`,
            [store_id,product_id]
        );
        // 2. Upsert inventory source of truth
        const invRes=await client.query(
            `INSERT INTO inventory (store_id, product_id, available_qty,reserved_qty,version,updated_at)
            VALUES ($1, $2, $3, 0, 1, NOW())
            ON CONFLICT (store_id, product_id) 
            DO UPDATE SET
                available_qty = EXCLUDED.available_qty,
                reserved_qty = 0,
                version = inventory.version+1,
                updated_at = NOW()
                RETURNING available_qty,reserved_qty,version`,
            [store_id,product_id,stock]
        );
        // 3. Bulk upsert users in one query (no N+1 loop)
        await client.query(
            `INSERT INTO users (id)
            SELECT DISTINCT u FROM unnest($1::text[]) AS u
            ON CONFLICT (id) DO NOTHING`,
            [userIds]
        );
        // 4. Write outbox event in the same transaction (no dual writes)
        await client.query(
            `INSERT INTO outbox_events(aggregate_type,aggregate_id,event_type,payload,correlation_id)
            VALUES (
            'INVENTORY',
            $1,
            'InventorySeeded',
            json_build_object(
                'store_id',$2::text,
                'product_id',$1::text,
                'available_qty',$3::int,
                'version',$4::int)
                ,
                $5
                )`,
                [product_id,store_id,invRes.rows[0].available_qty,invRes.rows[0].version,correlationId]
        );
        return invRes.rows[0];
    });
    const users=userIds.map((id)=>({
        id,
        token:signUserToken(id),
    }));
    req.log.info(
        {store_id,product_id,stock:seeded.available_qty,version:seeded.version,user_count:users.length},
        'Eval setup seeded'
    );
    return res.code(200).send({users});
    });
}