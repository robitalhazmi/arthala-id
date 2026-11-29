{% test numeric_range(model, column_name, min_value=none, max_value=none, inclusive=true) %}

select
    {{ column_name }} as invalid_value
from {{ model }}
where {{ column_name }} is not null
  and (
      isnan(cast({{ column_name }} as double))
      or not isfinite(cast({{ column_name }} as double))
      {% if min_value is not none %}
        {% if inclusive %}
          or cast({{ column_name }} as double) < {{ min_value }}
        {% else %}
          or cast({{ column_name }} as double) <= {{ min_value }}
        {% endif %}
      {% endif %}
      {% if max_value is not none %}
        {% if inclusive %}
          or cast({{ column_name }} as double) > {{ max_value }}
        {% else %}
          or cast({{ column_name }} as double) >= {{ max_value }}
        {% endif %}
      {% endif %}
  )

{% endtest %}
