connection: "shop"

include: "/views/*.view"

explore: orders {
  join: customers {
    type: left_outer
    relationship: many_to_one
    sql_on: ${orders.customer_id} = ${customers.id} ;;
  }
  join: regions {
    relationship: many_to_one
    sql_on: ${customers.region_id} = ${regions.id} ;;
  }
}
