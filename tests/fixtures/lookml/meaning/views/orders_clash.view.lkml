# Dimensions named like physical columns they do not read.
view: orders_clash {
  sql_table_name: orders ;;

  dimension: id {
    primary_key: yes
    type: number
    sql: ${TABLE}.id ;;
  }
  dimension: status_upper {
    type: string
    sql: UPPER(${TABLE}.status) ;;
  }
  dimension: status {
    type: string
    sql: ${TABLE}.state ;;
  }
  dimension: customer_id {
    type: number
    sql: ${TABLE}.legacy_ref ;;
  }
  dimension: is_paid {
    type: yesno
    sql: ${TABLE}.status = 'paid' ;;
  }

  measure: paid_cnt {
    type: number
    sql: SUM(CASE WHEN ${TABLE}.status = 'paid' THEN 1 END) ;;
  }
  measure: paid_by_column {
    type: sum
    sql: ${TABLE}.amount ;;
    filters: [is_paid: "yes"]
  }
  measure: paid_by_dimension {
    type: sum
    sql: ${TABLE}.amount ;;
    filters: [status: "paid"]
  }
}
