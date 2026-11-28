package com.dawn.ledger.api;

import org.springframework.web.bind.annotation.GetMapping;
import org.springframework.web.bind.annotation.PathVariable;
import org.springframework.web.bind.annotation.RequestMapping;
import org.springframework.web.bind.annotation.RestController;
import reactor.core.publisher.Flux;

@RestController
@RequestMapping("/api/v1/customers")
public class OfferQueryController
{

    private final OfferQueryRepository repository;

    public OfferQueryController(OfferQueryRepository repository)
    {
        this.repository = repository;
    }

    @GetMapping("/{customerId}/offers")
    public Flux<OfferRecord> getCustomerOffers(@PathVariable String customerId)
    {
        return repository.findRecentOffers(customerId);
    }
}
