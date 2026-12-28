view: orders {
  sql_table_name: orders ;;

  dimension: id {
    primary_key: yes
    type: number
    sql: ${TABLE}.id ;;
  }
  dimension: customer_id {
    type: number
    sql: ${TABLE}.customer_id ;;
  }
  dimension: status {
    type: string
  }
  dimension: amount {
    type: number
    sql: ${TABLE}.amount ;;
  }
  dimension_group: created {
    type: time
    timeframes: [raw, date, month, day_of_week]
    sql: ${TABLE}.created_at ;;
  }

  measure: count {
    type: count
  }
  measure: total_amount {
    type: sum
    sql: ${amount} ;;
  }
}
