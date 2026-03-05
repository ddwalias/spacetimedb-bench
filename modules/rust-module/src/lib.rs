use spacetimedb::{reducer, ReducerContext, Table};

#[spacetimedb::table(accessor = accounts, public)]
#[derive(Debug, Clone)]
pub struct Account {
    #[primary_key]
    #[index(hash)]
    pub id: u32,
    pub balance: i64,
}

#[reducer]
pub fn seed(ctx: &ReducerContext, n: u32, initial_balance: i64) -> Result<(), String> {
    for row in ctx.db.accounts().iter() {
        ctx.db.accounts().delete(row);
    }

    for id in 0..n {
        ctx.db.accounts().insert(Account {
            id,
            balance: initial_balance,
        });
    }

    Ok(())
}

#[reducer]
pub fn transfer(ctx: &ReducerContext, from: u32, to: u32, amount: u32) -> Result<(), String> {
    if from == to {
        return Err("same_account".into());
    }
    if amount == 0 {
        return Err("non_positive_amount".into());
    }

    let amount = amount as i64;

    let from_row = ctx
        .db
        .accounts()
        .id()
        .find(&from)
        .ok_or("account_missing")?;
    let to_row = ctx.db.accounts().id().find(&to).ok_or("account_missing")?;

    if from_row.balance < amount {
        return Err("insufficient_funds".into());
    }

    ctx.db.accounts().id().update(Account {
        id: from,
        balance: from_row.balance - amount,
    });

    ctx.db.accounts().id().update(Account {
        id: to,
        balance: to_row.balance + amount,
    });

    Ok(())
}
