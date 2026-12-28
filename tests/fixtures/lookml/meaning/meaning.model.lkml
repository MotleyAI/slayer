connection: "shop"

include: "/views/*.view"

explore: orders {
  join: customers {
    relationship: many_to_one
    sql_on: ${orders.customer_id} = ${customers.id} ;;
  }
}

explore: orders_clash {
  join: customers {
    relationship: many_to_one
    sql_on: ${orders_clash.customer_id} = ${customers.id} ;;
  }
}

explore: orders_inner {
  view_name: orders
  join: customers {
    type: inner
    relationship: many_to_one
    sql_on: ${orders.customer_id} = ${customers.id} ;;
  }
}

explore: orders_full {
  view_name: orders
  join: customers {
    type: full_outer
    relationship: many_to_one
    sql_on: ${orders.customer_id} = ${customers.id} ;;
  }
}
