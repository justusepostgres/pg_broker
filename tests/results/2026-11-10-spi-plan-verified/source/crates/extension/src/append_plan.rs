//! Opt-in reuse of one PostgreSQL-managed SPI plan per backend.
use pgrx::{datum::DatumWithOid, spi::OwnedPreparedStatement, JsonB, PgBuiltInOids, Spi};
use std::{cell::RefCell, mem::ManuallyDrop};

thread_local! {
    // Do not invoke PostgreSQL APIs from a TLS destructor during backend exit.
    // At most one saved plan remains here; process exit reclaims it. Replaced or
    // failed plans are dropped explicitly while executing inside PostgreSQL.
    static PLAN: RefCell<Option<ManuallyDrop<OwnedPreparedStatement>>> = const { RefCell::new(None) };
}

pub(super) fn execute(arguments: &[DatumWithOid<'_>]) -> pgrx::spi::Result<Option<JsonB>> {
    // Take, rather than borrow, across SQL execution: a trigger can re-enter the
    // extension, and a PostgreSQL error must not leave a RefCell borrowed. Failed
    // calls drop the owned plan; a subsequent call prepares anew. Only PostgreSQL
    // owns plan dependencies and invalidation, including transactional DDL.
    let cached = PLAN.with(|slot| slot.borrow_mut().take().map(ManuallyDrop::into_inner));
    let (plan, result) = Spi::connect_mut(|client| {
        let plan = match cached {
            Some(plan) => plan,
            None => client
                .prepare_mut(
                    "SELECT broker.append_bytes($1,$2,$3,$4,$5,$6)",
                    &[
                        PgBuiltInOids::TEXTOID.oid(),
                        PgBuiltInOids::INT4OID.oid(),
                        PgBuiltInOids::BYTEAOID.oid(),
                        PgBuiltInOids::INT4OID.oid(),
                        PgBuiltInOids::INT8OID.oid(),
                        PgBuiltInOids::JSONBOID.oid(),
                    ],
                )?
                .keep(),
        };
        let result = client
            .update(&plan, Some(1), arguments)?
            .first()
            .get_one::<JsonB>()?;
        Ok::<_, pgrx::spi::SpiError>((plan, result))
    })?;
    // A reentrant call may have populated the slot. Drop its plan outside the
    // RefCell borrow. The cache contains no record bytes or transaction state.
    let replaced = PLAN.with(|slot| slot.borrow_mut().replace(ManuallyDrop::new(plan)));
    drop(replaced.map(ManuallyDrop::into_inner));
    Ok(result)
}
