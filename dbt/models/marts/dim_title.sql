select title_id, title, genre
from {{ source('raw', 'titles') }}