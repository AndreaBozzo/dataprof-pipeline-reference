select
    o.order_id,
    o.customer_id,
    c.country_code,
    case
        when o.customer_id is null then 'guest'
        else r.region
    end as region,
    o.amount,
    o.currency,
    o.ordered_at,
    '{{ var("publication_id") }}' as publication_id
from {{ source('published', 'orders') }} as o
left join {{ source('published', 'customers') }} as c
    on o.customer_id = c.customer_id
left join {{ ref('country_regions') }} as r
    on c.country_code = r.country_code
