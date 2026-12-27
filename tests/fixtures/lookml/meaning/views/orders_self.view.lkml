# A dimension that transforms the column of its own name.
view: orders_self {
  sql_table_name: orders ;;

  dimension: id {
    primary_key: yes
    type: number
    sql: ${TABLE}.id ;;
  }
  dimension: status {
    type: string
    sql: UPPER(${TABLE}.status) ;;
  }

  measure: paid_sum {
    type: sum
    sql: ${TABLE}.amount ;;
    filters: [status: "PAID"]
  }
  measure: lower_paid_sum {
    type: sum
    sql: ${TABLE}.amount ;;
    filters: [status: "paid"]
  }
}
