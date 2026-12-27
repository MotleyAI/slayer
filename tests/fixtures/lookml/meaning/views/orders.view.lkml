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
  dimension: status_upper {
    type: string
    sql: UPPER(${TABLE}.status) ;;
  }
  dimension: tags {
    sql: ${TABLE}.tags ;;
  }
  dimension: amount_x2 {
    type: number
    sql: ${TABLE}.amount * 2 ;;
  }
  dimension: is_paid {
    type: yesno
    sql: ${TABLE}.status = 'paid' ;;
  }
  dimension_group: created {
    type: time
    timeframes: [date]
    sql: ${TABLE}.created_at ;;
  }

  measure: total {
    type: sum
    sql: ${TABLE}.amount ;;
  }
  measure: paid_cnt {
    type: number
    sql: SUM(CASE WHEN ${TABLE}.status = 'paid' THEN 1 END) ;;
  }
  measure: paid_amount {
    type: number
    sql: SUM(CASE WHEN ${TABLE}.status = 'paid' THEN ${TABLE}.amount END) ;;
  }
  measure: paid_sum {
    type: sum
    sql: ${TABLE}.amount ;;
    filters: [is_paid: "yes"]
  }
  measure: via_dotted {
    type: number
    sql: ${orders.paid_sum} ;;
  }
  measure: via_plain {
    type: number
    sql: ${paid_sum} ;;
  }
  measure: share {
    type: number
    sql: SUM(${TABLE}.amount) FILTER (WHERE ${TABLE}.status = 'paid') / COUNT(*) ;;
  }
  measure: tag_cnt {
    type: number
    sql: COUNT(${TABLE}.tags) ;;
  }
  measure: tag_kinds {
    type: count_distinct
    sql: ${TABLE}.tags ;;
  }
  measure: windowed {
    type: number
    sql: SUM(${TABLE}.amount) OVER () ;;
  }
  measure: statuses {
    type: list
    list_field: status_upper
  }
  measure: total_share {
    type: percent_of_total
    sql: ${total} ;;
  }
  measure: total_running {
    type: running_total
    sql: ${total} ;;
  }
  measure: total_vs_previous {
    type: percent_of_previous
    sql: ${total} ;;
  }
}
