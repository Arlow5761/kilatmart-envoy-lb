package inventory

type NewProduct struct {
	Name        string
	Description string
	Stock       int
}

type Product struct {
	id          string
	name        string
	description string
	stock       int
}

func (p Product) ID() string {
	return p.id
}

func (p Product) Name() string {
	return p.name
}

func (p Product) Description() string {
	return p.description
}

func (p Product) Stock() int {
	return p.stock
}

type Reservation struct {
	productId string
	orderId   string
	quantity  int
}

func (r Reservation) ProductID() string {
	return r.productId
}

func (r Reservation) OrderID() string {
	return r.orderId
}

func (r Reservation) Quantity() int {
	return r.quantity
}
