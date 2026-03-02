package exchange

import pb "github.com/coder-trader/goexclient/gen/go"

type OrderPlacer interface {
	PlaceOrder(*pb.Order) (pb.OrderStatus, error)
}

type Gateway interface {
	OrderPlacer
}
